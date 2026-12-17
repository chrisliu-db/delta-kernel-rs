//! Snapshot plans for VACUUM file reachability.
//!
//! Kernel returns plans only; connectors retain deletion, inventory, clone, and engine-specific
//! path policies.

use std::sync::{Arc, LazyLock};
use std::time::Duration;

use delta_kernel_derive::internal_api;
use url::Url;

use super::{Snapshot, SnapshotRef};
use crate::actions::{ADD_NAME, REMOVE_NAME};
use crate::expressions::{Expression as Expr, UnaryExpressionOp, lit};
use crate::plans::PlanBuilder;
use crate::scan::StatsOptions;
use crate::schema::{SchemaRef, lazy_schema_ref};
use crate::table_features::Operation as TableOperation;
use crate::{Engine, KernelError, KernelResult, Result};

const PATH: &str = "path";
const ABSOLUTE_PATH: &str = "absolute_path";
const RELATIVE_PATH: &str = "relative_path";
const DELETION_VECTOR: &str = "deletionVector";
const DELETION_TIMESTAMP: &str = "deletionTimestamp";

static PATH_INFO_SCHEMA: LazyLock<SchemaRef> = lazy_schema_ref! {
    nullable ABSOLUTE_PATH: STRING,
    nullable RELATIVE_PATH: STRING,
};

static REACHABLE_SCHEMA: LazyLock<SchemaRef> = lazy_schema_ref! {
    not_null ABSOLUTE_PATH: STRING,
    nullable RELATIVE_PATH: STRING,
};

impl Snapshot {
    /// Builds this snapshot's reachable-file paths as a composable plan relation.
    ///
    /// The plan emits `absolute_path` and nullable `relative_path` columns. Relative paths use
    /// Kernel URI encoding, including percent-encoded non-ASCII bytes. Live Adds and their DVs are
    /// reachable; Remove paths and DVs are reachable when `deletionTimestamp >= cutoff_ms` (a
    /// missing timestamp counts as 0). The cutoff comes from `now_ms` minus the supplied retention;
    /// no table-property default is applied. Remove timestamps are used for checkpoint tombstones
    /// and commit actions; CDC paths are not included. Without a checkpoint, all commits are
    /// replayed. Connectors can combine this snapshot's paths with other protected-path sets;
    /// clone discovery remains connector-owned.
    #[internal_api]
    #[cfg_attr(not(feature = "internal-api"), allow(dead_code))]
    #[tracing::instrument(
        name = "snapshot.get_reachable_data_files",
        skip_all,
        fields(enable_call_frame),
        err
    )]
    pub(crate) fn get_reachable_data_files(
        self: &SnapshotRef,
        engine: &dyn Engine,
        now_ms: i64,
        retention: Duration,
    ) -> Result<PlanBuilder> {
        ensure_cleanup_supported(self)?;
        if !self.built_as_latest {
            return Err(KernelError::unsupported(
                "reachable-data-files plan requires a snapshot built at the latest version",
            )
            .into());
        }
        let cutoff_ms = retention_cutoff_ms(now_ms, retention)?;
        self.get_reachable_data_files_with_cutoff(engine, cutoff_ms)
    }

    #[cfg_attr(not(feature = "internal-api"), allow(dead_code))]
    fn get_reachable_data_files_with_cutoff(
        self: &SnapshotRef,
        engine: &dyn Engine,
        cutoff_ms: i64,
    ) -> Result<PlanBuilder> {
        let table_root = self.table_root();
        let scan = Arc::clone(self)
            .scan_builder()
            .with_stats(StatsOptions::none())
            .build()?;
        let live_actions = scan.declarative_metadata_scan_plan_builder_with_tombstones(engine)?;
        let live_paths = match live_actions {
            Some(actions) => {
                let mut path_plans = vec![
                    file_paths_from_action(actions.clone(), table_root, ADD_NAME, PATH)?,
                    deletion_vector_paths_from_action(actions.clone(), table_root, ADD_NAME)?,
                ];
                let deletion_timestamp =
                    Expr::coalesce([Expr::column([REMOVE_NAME, DELETION_TIMESTAMP]), lit(0_i64)]);
                let retained_removes = actions.filter(deletion_timestamp.ge(lit(cutoff_ms)))?;
                path_plans.push(file_paths_from_action(
                    retained_removes.clone(),
                    table_root,
                    REMOVE_NAME,
                    PATH,
                )?);
                path_plans.push(deletion_vector_paths_from_action(
                    retained_removes,
                    table_root,
                    REMOVE_NAME,
                )?);
                PlanBuilder::union_all(path_plans)?
            }
            None => empty_reachable_plan()?,
        };

        Ok(live_paths)
    }
}

#[cfg_attr(not(feature = "internal-api"), allow(dead_code))]
fn ensure_cleanup_supported(snapshot: &SnapshotRef) -> Result<()> {
    snapshot
        .table_configuration()
        .ensure_operation_supported(TableOperation::Write)?;
    if snapshot.has_adaptive_metadata() {
        return Err(KernelError::unsupported(
            "data-file cleanup plans do not support adaptive-metadata tables",
        )
        .into());
    }
    Ok(())
}

#[cfg_attr(not(feature = "internal-api"), allow(dead_code))]
fn retention_cutoff_ms(now_ms: i64, retention: Duration) -> Result<i64> {
    let retention_ms = i64::try_from(retention.as_millis()).map_err(|_| {
        KernelError::generic(format!("deleted file retention {retention:?} is too large"))
    })?;
    Ok(now_ms.saturating_sub(retention_ms))
}

#[cfg_attr(not(feature = "internal-api"), allow(dead_code))]
fn empty_reachable_plan() -> Result<PlanBuilder> {
    Ok(PlanBuilder::values(REACHABLE_SCHEMA.clone(), vec![])?)
}

#[cfg_attr(not(feature = "internal-api"), allow(dead_code))]
fn file_paths_from_action(
    plan: PlanBuilder,
    table_root: &Url,
    action: &str,
    path_field: &str,
) -> KernelResult<PlanBuilder> {
    let path = Expr::column([action, path_field]);
    let path_info = resolve_file_path_expression(table_root, path.clone());
    plan.filter(path.is_not_null())?
        .project(path_info, PATH_INFO_SCHEMA.clone())?
        .filter(Expr::column([ABSOLUTE_PATH]).is_not_null())?
        .project(
            Expr::struct_from([Expr::column([ABSOLUTE_PATH]), Expr::column([RELATIVE_PATH])]),
            REACHABLE_SCHEMA.clone(),
        )
}

#[cfg_attr(not(feature = "internal-api"), allow(dead_code))]
fn deletion_vector_paths_from_action(
    plan: PlanBuilder,
    table_root: &Url,
    action: &str,
) -> KernelResult<PlanBuilder> {
    let descriptor = Expr::column([action, DELETION_VECTOR]);
    let path_info = deletion_vector_path_expression(table_root, descriptor.clone());
    plan.filter(descriptor.is_not_null())?
        .project(path_info, PATH_INFO_SCHEMA.clone())?
        .filter(Expr::column([ABSOLUTE_PATH]).is_not_null())?
        .project(
            Expr::struct_from([Expr::column([ABSOLUTE_PATH]), Expr::column([RELATIVE_PATH])]),
            REACHABLE_SCHEMA.clone(),
        )
}

#[cfg_attr(not(feature = "internal-api"), allow(dead_code))]
fn resolve_file_path_expression(table_root: &Url, path: Expr) -> Expr {
    Expr::unary(
        UnaryExpressionOp::ResolveFilePath,
        Expr::struct_from([lit(table_root.as_str()), path]),
    )
}

#[cfg_attr(not(feature = "internal-api"), allow(dead_code))]
fn deletion_vector_path_expression(table_root: &Url, descriptor: Expr) -> Expr {
    Expr::unary(
        UnaryExpressionOp::DeletionVectorPath,
        Expr::struct_from([lit(table_root.as_str()), descriptor]),
    )
}

#[cfg(test)]
mod tests;
