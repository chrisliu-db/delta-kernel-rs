//! Snapshot plans for VACUUM candidate discovery and file reachability.
//!
//! Kernel returns plans only; connectors retain deletion, inventory, clone, and engine-specific
//! path policies.

use std::sync::{Arc, LazyLock};
use std::time::Duration;

use delta_kernel_derive::internal_api;
use url::Url;

use super::{Snapshot, SnapshotRef};
use crate::actions::{ADD_NAME, CDC_FIELD, CDC_NAME, REMOVE_FIELD, REMOVE_NAME};
use crate::commit_range::CommitRange;
use crate::expressions::{Expression as Expr, Predicate, UnaryExpressionOp, col, column_name, lit};
use crate::history_manager::error::LogHistoryError;
use crate::history_manager::search::Bound;
use crate::history_manager::{HistoryCommitType, timestamp_to_version};
use crate::plans::PlanBuilder;
use crate::plans::ir::nodes::{Agg, ScanFile};
use crate::plans::ir::plan::Plan;
use crate::scan::StatsOptions;
use crate::schema::{DataType, SchemaRef, StructField, StructType, lazy_schema_ref};
use crate::table_features::Operation as TableOperation;
use crate::{Engine, KernelError, KernelResult, LogPath, Result, Scalar, Version};

const DEFAULT_DELETED_FILE_RETENTION: Duration = Duration::from_secs(7 * 24 * 60 * 60);
const PATH: &str = "path";
const ABSOLUTE_PATH: &str = "absolute_path";
const RELATIVE_PATH: &str = "relative_path";
const LAST_MODIFIED: &str = "last_modified";
const IS_DIR: &str = "is_dir";
const VERSION: &str = "version";
const DELETION_VECTOR: &str = "deletionVector";
const DELETION_TIMESTAMP: &str = "deletionTimestamp";
const DELTA_LOG_PREFIX: &str = "_delta_log/";
const DELTA_LOG_PREFIX_END: &str = "_delta_log0";

static PATH_INFO_SCHEMA: LazyLock<SchemaRef> = lazy_schema_ref! {
    nullable ABSOLUTE_PATH: STRING,
    nullable RELATIVE_PATH: STRING,
};

static REACHABLE_SCHEMA: LazyLock<SchemaRef> = lazy_schema_ref! {
    not_null ABSOLUTE_PATH: STRING,
    nullable RELATIVE_PATH: STRING,
};

static CANDIDATE_SCHEMA: LazyLock<SchemaRef> = lazy_schema_ref! {
    not_null ABSOLUTE_PATH: STRING,
    nullable RELATIVE_PATH: STRING,
};

static DATA_FILES_TO_DELETE_SCHEMA: LazyLock<SchemaRef> = lazy_schema_ref! {
    not_null PATH: STRING,
};

/// Candidate discovery mode for [`Snapshot::get_data_files_to_delete`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum DataFilesToDeleteMode {
    /// Recursively list the table root and return old, unprotected files.
    Full,
    /// Derive candidates from commits in `(anchor_version, V_cut]`. `None` means to start at
    /// version 0. The anchor is exclusive and the cut version is inclusive; CDC at the cut is
    /// eligible in that run.
    Lite { anchor_version: Option<Version> },
}

/// Inputs to [`Snapshot::get_data_files_to_delete`] that are not part of the table snapshot.
#[derive(Debug, Clone)]
pub struct DataFilesToDeleteOptions {
    now_ms: i64,
    deleted_file_retention: Option<Duration>,
    mode: DataFilesToDeleteMode,
    retention_safety_check: bool,
    include_directories: bool,
}

/// A cleanup query and the cutoff used to construct it.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct DataFilesToDeletePlan {
    /// Query yielding one non-null STRING `path` column, or `None` for a statically empty range.
    pub plan: Option<Plan>,
    /// Latest LITE version at or before the cutoff; `None` for FULL or if none exists.
    pub cut_version: Option<Version>,
    /// Retention cutoff in milliseconds since the Unix epoch.
    pub cutoff_ms: i64,
}

impl DataFilesToDeleteOptions {
    /// Options for a cleanup plan using the caller's clock and candidate source.
    pub fn new(now_ms: i64, mode: DataFilesToDeleteMode) -> Self {
        Self {
            now_ms,
            deleted_file_retention: None,
            mode,
            retention_safety_check: true,
            include_directories: false,
        }
    }

    /// Override `delta.deletedFileRetentionDuration` for this cleanup plan.
    ///
    /// A shorter interval can delete files needed by concurrent readers or writers. An interval
    /// longer than available checkpoint or log history may also prevent complete discovery.
    pub fn with_deleted_file_retention(mut self, retention: Duration) -> Self {
        self.deleted_file_retention = Some(retention);
        self
    }

    /// Enable or disable the check against the table's deleted-file retention. Enabled by default.
    pub fn with_retention_safety_check(mut self, enabled: bool) -> Self {
        self.retention_safety_check = enabled;
        self
    }

    /// Include listed old directories in FULL output. Disabled by default.
    ///
    /// Directory paths may be non-empty and MUST be deleted non-recursively. Callers should process
    /// children first or retry parents later, and account for concurrent writers.
    pub fn with_include_directories(mut self, include: bool) -> Self {
        self.include_directories = include;
        self
    }
}

impl Snapshot {
    /// Builds a plan of table-root paths that Delta-level VACUUM may delete.
    ///
    /// FULL lists old files, optionally including directories. It excludes root-level hidden paths
    /// beginning with `_` or `.`, except `_change_data*`, `_delta_index*`, and physical partition
    /// directories; `_delta_log` is always excluded. Nested hidden paths, engine-specific
    /// directories, table-kind and clone protection remain connector-owned. FULL relies on
    /// transactions finishing within the retention period to protect in-flight files.
    ///
    /// LITE derives candidates from Remove, deletion-vector and CDC actions after the exclusive
    /// anchor through the returned cut version, inclusive. Remove paths qualify when their deletion
    /// timestamp is before the cutoff; a missing timestamp counts as zero. Live Adds and retained
    /// Removes, including their deletion vectors, are protected. Paths outside the table root are
    /// excluded. Anchored LITE assumes deletion timestamps do not exceed their commit times;
    /// otherwise a clock-skewed Remove deferred as recent can fall behind the next anchor.
    ///
    /// Use a fresh latest snapshot and, for catalog-managed tables, the latest ratified log tail.
    /// Kernel rejects version-pinned snapshots but cannot detect later commits. The caller executes
    /// the plan, applies remaining protections and deletes paths non-recursively. A longer
    /// retention than available checkpoint or log history may prevent complete discovery.
    ///
    /// Returns an error for unsupported tables, unsafe retention overrides, or unavailable history.
    #[tracing::instrument(
        name = "snapshot.get_data_files_to_delete",
        skip_all,
        fields(enable_call_frame),
        err
    )]
    pub fn get_data_files_to_delete(
        self: &SnapshotRef,
        engine: &dyn Engine,
        options: &DataFilesToDeleteOptions,
    ) -> Result<DataFilesToDeletePlan> {
        ensure_cleanup_supported(self)?;
        if !self.built_as_latest {
            return Err(KernelError::unsupported(
                "data-file cleanup requires a snapshot built at the latest version",
            )
            .into());
        }
        let table_retention = self
            .table_properties()
            .deleted_file_retention_duration
            .unwrap_or(DEFAULT_DELETED_FILE_RETENTION);
        let retention = options.deleted_file_retention.unwrap_or(table_retention);
        if options.retention_safety_check && retention < table_retention {
            return Err(KernelError::generic(format!(
                "retention {retention:?} is shorter than table retention {table_retention:?}"
            ))
            .into());
        }
        let cutoff_ms = retention_cutoff_ms(options.now_ms, retention)?;
        let (candidates, directories, cut_version) = match options.mode {
            DataFilesToDeleteMode::Full => {
                let partitions = self
                    .table_configuration()
                    .physical_partition_columns()
                    .collect::<Vec<_>>();
                let (files, directories) = full_candidates(
                    self.table_root().clone(),
                    cutoff_ms,
                    &partitions,
                    options.include_directories,
                )?;
                (files, directories, None)
            }
            DataFilesToDeleteMode::Lite { anchor_version } => {
                let cut_version = resolve_cut_version(self, engine, cutoff_ms)?;
                (
                    lite_candidates(self, engine, anchor_version, cut_version, cutoff_ms)?,
                    None,
                    cut_version,
                )
            }
        };
        let reachable = self.get_reachable_data_files_with_cutoff(engine, cutoff_ms)?;
        let table_relative = candidates
            .filter(col!(RELATIVE_PATH).is_not_null())?
            .anti_join(
                reachable.clone(),
                [column_name!(ABSOLUTE_PATH)],
                [column_name!(ABSOLUTE_PATH)],
            )?
            .anti_join(
                reachable,
                [column_name!(RELATIVE_PATH)],
                [column_name!(RELATIVE_PATH)],
            )?;
        let eligible = match directories {
            Some(directories) => PlanBuilder::union_all([table_relative, directories])?,
            None => table_relative,
        };
        let distinct = eligible.aggregate_by([column_name!(ABSOLUTE_PATH)], |aggs| {
            aggs.aggregate_as(Agg::count_star(), "candidate_count")
        })?;
        let output = distinct.project(
            Expr::struct_from([col!(ABSOLUTE_PATH)]),
            DATA_FILES_TO_DELETE_SCHEMA.clone(),
        )?;
        Ok(DataFilesToDeletePlan {
            plan: output.build_opt()?,
            cut_version,
            cutoff_ms,
        })
    }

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

fn retention_cutoff_ms(now_ms: i64, retention: Duration) -> Result<i64> {
    let retention_ms = i64::try_from(retention.as_millis()).map_err(|_| {
        KernelError::generic(format!("deleted file retention {retention:?} is too large"))
    })?;
    Ok(now_ms.saturating_sub(retention_ms))
}

fn resolve_cut_version(
    snapshot: &Snapshot,
    engine: &dyn Engine,
    cutoff_ms: i64,
) -> Result<Option<Version>> {
    match timestamp_to_version(
        snapshot,
        engine,
        cutoff_ms,
        Bound::GreatestLower,
        HistoryCommitType::Published,
    ) {
        Ok(commit) => Ok(Some(commit.version)),
        Err(LogHistoryError::TimestampOutOfRange { .. }) => Ok(None),
        Err(error) => Err(KernelError::LogHistory(Box::new(error)).into()),
    }
}

fn full_candidates(
    base_url: Url,
    cutoff_ms: i64,
    partitions: &[String],
    include_directories: bool,
) -> KernelResult<(PlanBuilder, Option<PlanBuilder>)> {
    full_candidates_from_listing(
        PlanBuilder::list_files(base_url)?,
        cutoff_ms,
        partitions,
        include_directories,
    )
}

fn full_candidates_from_listing(
    listing: PlanBuilder,
    cutoff_ms: i64,
    partitions: &[String],
    include_directories: bool,
) -> KernelResult<(PlanBuilder, Option<PlanBuilder>)> {
    let relative_path = col!(RELATIVE_PATH);
    let projected_paths = Expr::struct_from([
        Expr::unary(
            UnaryExpressionOp::UriEncodeFileLocation,
            col!(ABSOLUTE_PATH),
        ),
        Expr::unary(
            UnaryExpressionOp::UriEncodeFileLocation,
            relative_path.clone(),
        ),
    ]);
    let hidden = Predicate::or(
        path_range(relative_path.clone(), "_", "`"),
        path_range(relative_path.clone(), ".", "/"),
    );
    let mut exemptions = Predicate::or(
        path_range(relative_path.clone(), "_change_data", "_change_datb"),
        path_range(relative_path.clone(), "_delta_index", "_delta_indey"),
    );
    for partition in partitions
        .iter()
        .filter(|name| name.starts_with('_') || name.starts_with('.'))
    {
        exemptions = Predicate::or(
            exemptions,
            path_range(
                relative_path.clone(),
                &format!("{partition}="),
                &format!("{partition}>"),
            ),
        );
    }
    let eligible_path = Predicate::and(
        relative_path.clone().ne(lit("")),
        Predicate::and(
            Predicate::not(in_delta_log_path(relative_path.clone())),
            Predicate::or(Predicate::not(hidden), exemptions),
        ),
    );
    let eligible = Predicate::and(
        col!(ABSOLUTE_PATH).is_not_null(),
        Predicate::and(col!(LAST_MODIFIED).lt(lit(cutoff_ms)), eligible_path),
    );
    let files = listing
        .clone()
        .filter(Predicate::and(
            eligible.clone(),
            col!(IS_DIR).eq(lit(false)),
        ))?
        .project(projected_paths.clone(), CANDIDATE_SCHEMA.clone())?;
    let directories = if include_directories {
        Some(
            listing
                .filter(Predicate::and(eligible, col!(IS_DIR).eq(lit(true))))?
                .project(projected_paths, CANDIDATE_SCHEMA.clone())?,
        )
    } else {
        None
    };
    Ok((files, directories))
}

fn path_range(path: Expr, start: &str, end: &str) -> Predicate {
    Predicate::and(path.clone().ge(lit(start)), path.lt(lit(end)))
}

fn in_delta_log_path(relative_path: Expr) -> Predicate {
    Predicate::or(
        relative_path.clone().eq(lit("_delta_log")),
        Predicate::and(
            relative_path.clone().ge(lit(DELTA_LOG_PREFIX)),
            relative_path.lt(lit(DELTA_LOG_PREFIX_END)),
        ),
    )
}

fn lite_candidates(
    snapshot: &SnapshotRef,
    engine: &dyn Engine,
    anchor_version: Option<Version>,
    cut_version: Option<Version>,
    cutoff_ms: i64,
) -> Result<PlanBuilder> {
    let Some(cut_version) = cut_version else {
        return empty_candidate_plan().map_err(Into::into);
    };
    let start_version = match anchor_version {
        Some(anchor) if anchor >= cut_version => return empty_candidate_plan().map_err(Into::into),
        Some(anchor) => match anchor.checked_add(1) {
            Some(version) => version,
            None => return empty_candidate_plan().map_err(Into::into),
        },
        None => 0,
    };
    if start_version > cut_version {
        return empty_candidate_plan().map_err(Into::into);
    }

    let commits = commit_actions_plan(snapshot, engine, start_version, cut_version)?;
    let root = snapshot.table_root();
    let deletion_timestamp =
        Expr::coalesce([Expr::column([REMOVE_NAME, DELETION_TIMESTAMP]), lit(0_i64)]);
    let expired_removes = commits
        .clone()
        .filter(deletion_timestamp.lt(lit(cutoff_ms)))?;
    let remove_paths = file_paths_from_action(expired_removes.clone(), root, REMOVE_NAME, PATH)?;
    let remove_dvs = deletion_vector_paths_from_action(expired_removes, root, REMOVE_NAME)?;
    let cdc_paths = file_paths_from_action(commits, root, CDC_NAME, PATH)?;
    let relative_path = col!(RELATIVE_PATH);
    let not_in_delta_log = Predicate::and(
        relative_path.clone().is_not_null(),
        Predicate::not(in_delta_log_path(relative_path)),
    );
    let candidates = path_info_candidates(PlanBuilder::union_all([
        remove_paths,
        remove_dvs,
        cdc_paths,
    ])?)?
    .filter(not_in_delta_log)?;
    deduplicate_candidates(candidates).map_err(Into::into)
}

fn empty_candidate_plan() -> KernelResult<PlanBuilder> {
    PlanBuilder::values(CANDIDATE_SCHEMA.clone(), vec![])
}

fn project_action_field(field: &StructField, names: &[&str]) -> KernelResult<StructField> {
    let DataType::Struct(schema) = field.data_type() else {
        return Err(KernelError::schema(format!(
            "{} action field must contain a struct",
            field.name()
        )));
    };
    Ok(StructField::nullable(
        field.name(),
        schema.project_as_struct(names)?,
    ))
}

fn commit_read_schema() -> KernelResult<SchemaRef> {
    Ok(Arc::new(StructType::try_new([
        project_action_field(&REMOVE_FIELD, &[PATH, DELETION_VECTOR, DELETION_TIMESTAMP])?,
        project_action_field(&CDC_FIELD, &[PATH])?,
        StructField::not_null(VERSION, DataType::LONG),
    ])?))
}

fn commit_actions_plan(
    snapshot: &SnapshotRef,
    engine: &dyn Engine,
    start_version: Version,
    end_version: Version,
) -> Result<PlanBuilder> {
    let schema = commit_read_schema()?;
    if start_version > end_version {
        return Ok(PlanBuilder::values(schema, vec![])?);
    }

    let mut builder = CommitRange::builder_for(snapshot.table_root().as_str(), start_version)
        .with_end_version(end_version);
    if snapshot.table_configuration().is_catalog_managed() {
        let log_tail = snapshot
            .log_segment()
            .listed
            .staged_commits()
            .filter(|path| path.version <= snapshot.version())
            .map(|path| LogPath::try_new(path.location.clone()))
            .collect::<KernelResult<Vec<_>>>()?;
        builder = builder.with_log_tail(log_tail, snapshot.version());
    }
    let commit_range = builder.build(engine)?;
    let files = commit_range
        .commit_files()?
        .iter()
        .map(|path| {
            Ok(ScanFile {
                meta: path.location.clone(),
                file_constants: vec![Scalar::Long(path.version_as_i64()?)],
            })
        })
        .collect::<KernelResult<Vec<_>>>()?;
    Ok(PlanBuilder::scan_json(files, &[VERSION], schema)?)
}

fn empty_reachable_plan() -> Result<PlanBuilder> {
    Ok(PlanBuilder::values(REACHABLE_SCHEMA.clone(), vec![])?)
}

fn deduplicate_candidates(plan: PlanBuilder) -> KernelResult<PlanBuilder> {
    plan.aggregate_by(
        [column_name!(ABSOLUTE_PATH), column_name!(RELATIVE_PATH)],
        |aggregates| aggregates.aggregate_as(Agg::count_star(), "candidate_count"),
    )?
    .project(
        Expr::struct_from([Expr::column([ABSOLUTE_PATH]), Expr::column([RELATIVE_PATH])]),
        CANDIDATE_SCHEMA.clone(),
    )
}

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

fn resolve_file_path_expression(table_root: &Url, path: Expr) -> Expr {
    Expr::unary(
        UnaryExpressionOp::ResolveFilePath,
        Expr::struct_from([lit(table_root.as_str()), path]),
    )
}

fn deletion_vector_path_expression(table_root: &Url, descriptor: Expr) -> Expr {
    Expr::unary(
        UnaryExpressionOp::DeletionVectorPath,
        Expr::struct_from([lit(table_root.as_str()), descriptor]),
    )
}

fn path_info_candidates(plan: PlanBuilder) -> KernelResult<PlanBuilder> {
    plan.filter(Expr::column([ABSOLUTE_PATH]).is_not_null())?
        .project(
            Expr::struct_from([Expr::column([ABSOLUTE_PATH]), Expr::column([RELATIVE_PATH])]),
            CANDIDATE_SCHEMA.clone(),
        )
}

#[cfg(test)]
mod tests;
