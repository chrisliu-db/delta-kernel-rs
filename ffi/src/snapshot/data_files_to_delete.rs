//! FFI entry point for Snapshot reachable data-file plans.

use std::time::Duration;

use delta_kernel::snapshot::SnapshotRef;
use delta_kernel::{Engine, Operation};

use crate::error::{ExternResult, IntoExternResult};
use crate::handle::Handle;
use crate::panic::catch_panic;
use crate::{KernelOwnedBytes, SharedExternEngine, SharedSnapshot};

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
    use test_utils::{TestAction, actions_to_string};

    use super::snapshot_reachable_data_files_plan;
    use crate::ffi_test_utils::{ok_or_panic, setup_snapshot};
    use crate::{free_engine, free_snapshot};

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
}
