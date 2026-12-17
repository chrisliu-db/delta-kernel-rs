//! FFI entry point for Snapshot data-file cleanup plans.

use std::time::Duration;

use delta_kernel::snapshot::{DataFilesToDeleteMode, DataFilesToDeleteOptions, SnapshotRef};
use delta_kernel::{Engine, KernelError, Operation, Version};

use crate::error::{ExternResult, IntoExternResult};
use crate::handle::Handle;
use crate::panic::catch_panic;
use crate::{KernelOwnedBytes, OptionalValue, SharedExternEngine, SharedSnapshot};

/// Candidate source for [`snapshot_data_files_to_delete_plan`].
///
/// `Lite` uses `anchor_version` to choose the range; `Full` requires that argument to be `None`.
///
/// cbindgen:prefix-with-name=true
#[repr(C)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FfiDataFilesToDeleteMode {
    /// Discover old files, optionally including directories, by listing the table root.
    Full,
    /// Discover candidates by scanning log actions after `anchor_version`.
    Lite,
}

/// Serialized cleanup plan and the cutoff used to construct it.
///
/// Only `plan` owns memory; free a present value with [`crate::free_kernel_bytes`].
#[repr(C)]
pub struct FfiDataFilesToDeletePlan {
    /// Serialized query plan, or `None` for a statically empty LITE range.
    pub plan: OptionalValue<KernelOwnedBytes>,
    /// Latest LITE version at or before the cutoff, or `None` for FULL or no matching version.
    pub cut_version: OptionalValue<u64>,
    /// Retention cutoff in milliseconds since the Unix epoch.
    pub cutoff_ms: i64,
}

/// Build a snapshot cleanup plan and return its cutoff and optional serialized query.
///
/// Pass a freshly built latest snapshot and, for catalog-managed tables, the latest ratified log
/// tail. FULL lists old files and optionally directories; LITE reads actions after the exclusive
/// anchor through the returned cut version. Only table-root paths are candidates.
/// `check_retention_duration` rejects overrides shorter than table retention; `include_directories`
/// enables FULL directory candidates. Connectors must apply remaining protections and delete
/// paths non-recursively. See
/// [`Snapshot::get_data_files_to_delete`](delta_kernel::Snapshot::get_data_files_to_delete) for the
/// retention, hidden-path and concurrency requirements. Free a present plan with
/// [`crate::free_kernel_bytes`].
///
/// # Safety
///
/// `snapshot` and `engine` must be valid handles. `mode` and both `OptionalValue` tags must be
/// valid C enum variants. The function borrows both handles but clones the underlying snapshot
/// reference for the duration of plan construction.
#[cfg(feature = "declarative-plans")]
#[allow(clippy::too_many_arguments)]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn snapshot_data_files_to_delete_plan(
    snapshot: Handle<SharedSnapshot>,
    engine: Handle<SharedExternEngine>,
    mode: FfiDataFilesToDeleteMode,
    now_ms: i64,
    deleted_file_retention_ms: OptionalValue<u64>,
    anchor_version: OptionalValue<u64>,
    check_retention_duration: bool,
    include_directories: bool,
) -> ExternResult<FfiDataFilesToDeletePlan> {
    let extern_engine = unsafe { engine.as_ref() };
    let result = catch_panic(|| {
        let snapshot = unsafe { snapshot.clone_as_arc() };
        let inner_engine = extern_engine.engine();
        snapshot_data_files_to_delete_plan_impl(
            &snapshot,
            inner_engine.as_ref(),
            mode,
            now_ms,
            deleted_file_retention_ms,
            anchor_version,
            check_retention_duration,
            include_directories,
        )
    });
    unsafe { result.into_extern_result(&extern_engine) }
}

#[cfg(feature = "declarative-plans")]
#[allow(clippy::too_many_arguments)]
fn snapshot_data_files_to_delete_plan_impl(
    snapshot: &SnapshotRef,
    engine: &dyn Engine,
    mode: FfiDataFilesToDeleteMode,
    now_ms: i64,
    deleted_file_retention_ms: OptionalValue<u64>,
    anchor_version: OptionalValue<u64>,
    check_retention_duration: bool,
    include_directories: bool,
) -> delta_kernel::Result<FfiDataFilesToDeletePlan> {
    let anchor_version: Option<Version> = anchor_version.into();
    let mode = match mode {
        FfiDataFilesToDeleteMode::Full if anchor_version.is_some() => {
            return Err(KernelError::generic(
                "anchor_version is only valid for LITE candidate discovery",
            )
            .into());
        }
        FfiDataFilesToDeleteMode::Full => DataFilesToDeleteMode::Full,
        FfiDataFilesToDeleteMode::Lite => DataFilesToDeleteMode::Lite { anchor_version },
    };
    let options = DataFilesToDeleteOptions::new(now_ms, mode)
        .with_retention_safety_check(check_retention_duration)
        .with_include_directories(include_directories);
    let options = match deleted_file_retention_ms.into() {
        Some(retention_ms) => {
            options.with_deleted_file_retention(Duration::from_millis(retention_ms))
        }
        None => options,
    };
    let result = snapshot.get_data_files_to_delete(engine, &options)?;
    Ok(FfiDataFilesToDeletePlan {
        plan: result
            .plan
            .map(|plan| Operation::QueryPlan(plan).to_proto_bytes().into())
            .into(),
        cut_version: result.cut_version.into(),
        cutoff_ms: result.cutoff_ms,
    })
}

/// Build one snapshot's reachable-path relation as serialized QueryPlan bytes.
///
/// Connectors can compose this plan with their own candidate relation, including file inventory,
/// then apply connector-specific protections and deletion. Live Adds and their DVs come from
/// snapshot replay. The caller supplies the current time and effective retention in milliseconds;
/// Kernel computes their difference as the cutoff. Checkpoint tombstones are protected when their
/// `deletionTimestamp` is at or after that cutoff, with missing timestamps counting as 0. Remove
/// actions use the same timestamp rule. DVs from live Adds and retained Removes are included; CDC
/// paths are not. The supplied retention is used directly without a table-property default. The
/// plan has non-null `absolute_path` and nullable `relative_path` columns. Pass a freshly built
/// snapshot at its latest visible version.
///
/// # Safety
///
/// `snapshot` and `engine` must be valid handles. The function borrows both handles and clones the
/// snapshot reference for this call.
#[cfg(feature = "declarative-plans")]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn snapshot_reachable_data_files_plan(
    snapshot: Handle<SharedSnapshot>,
    engine: Handle<SharedExternEngine>,
    now_ms: i64,
    retention_ms: u64,
) -> ExternResult<KernelOwnedBytes> {
    let extern_engine = unsafe { engine.as_ref() };
    let result = catch_panic(|| {
        let snapshot = unsafe { snapshot.clone_as_arc() };
        let inner_engine = extern_engine.engine();
        snapshot_reachable_data_files_plan_impl(
            &snapshot,
            inner_engine.as_ref(),
            now_ms,
            retention_ms,
        )
    });
    unsafe { result.into_extern_result(&extern_engine) }
}

#[cfg(feature = "declarative-plans")]
fn snapshot_reachable_data_files_plan_impl(
    snapshot: &SnapshotRef,
    engine: &dyn Engine,
    now_ms: i64,
    retention_ms: u64,
) -> delta_kernel::Result<KernelOwnedBytes> {
    let plan = snapshot
        .get_reachable_data_files(engine, now_ms, Duration::from_millis(retention_ms))?
        .build()?;
    Ok(Operation::QueryPlan(plan).to_proto_bytes().into())
}

#[cfg(all(test, feature = "declarative-plans"))]
mod tests {
    use delta_kernel::plans::proto::operation as proto_op;
    use prost::Message as _;
    use rstest::rstest;
    use test_utils::{TestAction, actions_to_string};

    use super::{
        FfiDataFilesToDeleteMode, snapshot_data_files_to_delete_plan,
        snapshot_reachable_data_files_plan,
    };
    use crate::error::FFIKernelError;
    use crate::ffi_test_utils::{assert_extern_result_error_contains, ok_or_panic, setup_snapshot};
    use crate::{OptionalValue, free_engine, free_snapshot};

    #[tokio::test]
    async fn returns_serialized_query_plan() {
        let (engine, snapshot) = setup_snapshot(actions_to_string(vec![
            TestAction::Metadata,
            TestAction::Add("part-1.parquet".to_owned()),
        ]))
        .await
        .unwrap();

        let result = unsafe {
            snapshot_data_files_to_delete_plan(
                snapshot.shallow_copy(),
                engine.shallow_copy(),
                FfiDataFilesToDeleteMode::Full,
                i64::MAX,
                OptionalValue::None,
                OptionalValue::None,
                true,
                false,
            )
        };
        let result = ok_or_panic(result);
        assert!(matches!(result.cut_version, OptionalValue::None));
        assert_eq!(result.cutoff_ms, i64::MAX - 7 * 24 * 60 * 60 * 1000);
        let bytes = match result.plan {
            OptionalValue::Some(bytes) => unsafe { bytes.into_vec() },
            OptionalValue::None => panic!("expected a FULL plan"),
        };
        let operation = proto_op::Operation::decode(bytes.as_slice()).unwrap();
        assert!(matches!(
            operation.op,
            Some(proto_op::operation::Op::QueryPlan(_))
        ));

        unsafe {
            free_snapshot(snapshot);
            free_engine(engine);
        }
    }

    #[rstest]
    #[case::reject(true)]
    #[case::allow(false)]
    #[tokio::test]
    async fn retention_override_respects_safety_check(#[case] check: bool) {
        let (engine, snapshot) = setup_snapshot(actions_to_string(vec![TestAction::Metadata]))
            .await
            .unwrap();
        let result = unsafe {
            snapshot_data_files_to_delete_plan(
                snapshot.shallow_copy(),
                engine.shallow_copy(),
                FfiDataFilesToDeleteMode::Full,
                i64::MAX,
                OptionalValue::Some(0),
                OptionalValue::None,
                check,
                false,
            )
        };
        if check {
            assert_extern_result_error_contains(
                result,
                FFIKernelError::GenericError,
                "shorter than table retention",
            );
        } else {
            let result = ok_or_panic(result);
            assert_eq!(result.cutoff_ms, i64::MAX);
            assert!(matches!(result.cut_version, OptionalValue::None));
            if let OptionalValue::Some(bytes) = result.plan {
                drop(unsafe { bytes.into_vec() });
            }
        }
        unsafe {
            free_snapshot(snapshot);
            free_engine(engine);
        }
    }

    #[tokio::test]
    async fn returns_serialized_reachable_paths_plan() {
        let (engine, snapshot) = setup_snapshot(actions_to_string(vec![
            TestAction::Metadata,
            TestAction::Add("part-1.parquet".to_owned()),
        ]))
        .await
        .unwrap();

        let result = unsafe {
            snapshot_reachable_data_files_plan(
                snapshot.shallow_copy(),
                engine.shallow_copy(),
                i64::MAX,
                0,
            )
        };
        let bytes = unsafe { ok_or_panic(result).into_vec() };
        let operation = proto_op::Operation::decode(bytes.as_slice()).unwrap();
        let Some(proto_op::operation::Op::QueryPlan(plan)) = operation.op else {
            panic!("expected a reachable-path QueryPlan");
        };
        assert!(!plan.nodes.is_empty());

        unsafe {
            free_snapshot(snapshot);
            free_engine(engine);
        }
    }

    #[tokio::test]
    async fn rejects_full_mode_with_lite_anchor() {
        let (engine, snapshot) = setup_snapshot(actions_to_string(vec![
            TestAction::Metadata,
            TestAction::Add("part-1.parquet".to_owned()),
        ]))
        .await
        .unwrap();

        let result = unsafe {
            snapshot_data_files_to_delete_plan(
                snapshot.shallow_copy(),
                engine.shallow_copy(),
                FfiDataFilesToDeleteMode::Full,
                i64::MAX,
                OptionalValue::None,
                OptionalValue::Some(0),
                true,
                false,
            )
        };
        assert_extern_result_error_contains(
            result,
            FFIKernelError::GenericError,
            "anchor_version is only valid for LITE",
        );

        unsafe {
            free_snapshot(snapshot);
            free_engine(engine);
        }
    }

    #[tokio::test]
    async fn returns_none_for_empty_lite_range() {
        let (engine, snapshot) = setup_snapshot(actions_to_string(vec![
            TestAction::Metadata,
            TestAction::Add("part-1.parquet".to_owned()),
        ]))
        .await
        .unwrap();

        let result = unsafe {
            snapshot_data_files_to_delete_plan(
                snapshot.shallow_copy(),
                engine.shallow_copy(),
                FfiDataFilesToDeleteMode::Lite,
                i64::MAX,
                OptionalValue::None,
                OptionalValue::Some(0),
                true,
                false,
            )
        };
        let result = ok_or_panic(result);
        assert!(matches!(result.plan, OptionalValue::None));
        assert!(matches!(result.cut_version, OptionalValue::Some(0)));
        assert_eq!(result.cutoff_ms, i64::MAX - 7 * 24 * 60 * 60 * 1000);

        unsafe {
            free_snapshot(snapshot);
            free_engine(engine);
        }
    }
}
