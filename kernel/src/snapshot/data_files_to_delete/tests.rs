use std::time::{SystemTime, UNIX_EPOCH};

use rstest::rstest;
use test_utils::table_builder::{FeatureSet, TestTableBuilder};
use test_utils::{add_commit, delta_path_for_version};

use super::*;
use crate::Version;
use crate::arrow::array::{Array as _, StringArray};
use crate::engine::sync::SyncEngine;
use crate::plans::ir::plan::Plan;
use crate::unit_test_utils::plans::execute_plan;

fn execute_paths(engine: &dyn Engine, plan: Option<Plan>) -> KernelResult<Vec<String>> {
    let Some(plan) = plan else {
        return Ok(Vec::new());
    };
    let mut paths = Vec::new();
    for batch in execute_plan(engine, plan)? {
        let values = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| KernelError::schema("cleanup plan output must be a string path"))?;
        for row in 0..values.len() {
            if !values.is_null(row) {
                paths.push(values.value(row).to_owned());
            }
        }
    }
    Ok(paths)
}

fn future_now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system clock must be after the Unix epoch")
        .as_millis() as i64
        + 60_000
}

fn remove_action(path: &str, deletion_timestamp: Option<i64>) -> String {
    let mut remove = serde_json::json!({
        "path": path,
        "partitionValues": {},
        "size": 1,
        "modificationTime": 0,
        "dataChange": true
    });
    if let Some(timestamp) = deletion_timestamp {
        remove["deletionTimestamp"] = timestamp.into();
    }
    serde_json::json!({ "remove": remove }).to_string()
}

fn sorted(mut paths: Vec<String>) -> Vec<String> {
    paths.sort();
    paths.dedup();
    paths
}

fn delete_commit(engine: &SyncEngine, table_root: &str, version: Version) -> crate::Result<()> {
    let root = Url::parse(table_root).expect("table root should be valid");
    let commit = root
        .join(delta_path_for_version(version, "json").as_ref())
        .expect("commit URL should be valid");
    engine.storage_handler().delete(&commit)?;
    Ok(())
}

#[cfg(feature = "adaptive-metadata-in-dev")]
#[test]
fn reachable_plan_rejects_adaptive_metadata_tables() -> crate::Result<()> {
    let (engine, table_root) =
        crate::unit_test_utils::adaptive_metadata_fixtures::setup_adaptive_metadata_table();
    let snapshot = Snapshot::builder_for(table_root.as_str()).build(&engine)?;
    let now_ms = future_now_ms();

    test_utils::assert_result_error_with_message(
        snapshot.get_reachable_data_files(&engine, now_ms, Duration::ZERO),
        "do not support adaptive-metadata tables",
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn checkpoint_reachability_uses_remove_dv_without_cdc() -> crate::Result<()> {
    let table = TestTableBuilder::new()
        .with_features(
            FeatureSet::new()
                .deletion_vectors()
                .change_data_feed()
                .ict(),
        )
        .build()
        .expect("test table build should succeed");
    let store = table.store().clone();
    let engine = SyncEngine::new_with_store(store.clone());
    let cutoff_ms = future_now_ms();
    let dv = serde_json::json!({
        "storageType": "u",
        "pathOrInlineDv": "ab^-aqEH.-t@S}K{vb[*k^",
        "offset": 0,
        "sizeInBytes": 4,
        "cardinality": 1
    });
    let first_commit = [
        serde_json::json!({
            "commitInfo": {
                "timestamp": cutoff_ms.saturating_sub(1_000),
                "inCommitTimestamp": cutoff_ms.saturating_sub(1_000)
            }
        })
        .to_string(),
        serde_json::json!({
            "add": {
                "path": "replaced.parquet",
                "partitionValues": {},
                "size": 1,
                "modificationTime": 0,
                "dataChange": true,
                "deletionVector": dv
            }
        })
        .to_string(),
        serde_json::json!({"cdc": {"path": "cdc-before-checkpoint.parquet"}}).to_string(),
    ]
    .join("\n");
    add_commit(table.table_root(), store.as_ref(), 1, first_commit)
        .await
        .expect("first action commit should be written");
    let second_commit = [
        serde_json::json!({
            "commitInfo": {
                "timestamp": cutoff_ms.saturating_sub(500),
                "inCommitTimestamp": cutoff_ms.saturating_sub(500)
            }
        })
        .to_string(),
        serde_json::json!({
            "remove": {
                "path": "replaced.parquet",
                "partitionValues": {},
                "size": 1,
                "modificationTime": 0,
                "dataChange": true,
                "deletionTimestamp": cutoff_ms,
                "deletionVector": dv
            }
        })
        .to_string(),
        serde_json::json!({"cdc": {"path": "cdc-at-checkpoint.parquet"}}).to_string(),
    ]
    .join("\n");
    add_commit(table.table_root(), store.as_ref(), 2, second_commit)
        .await
        .expect("second action commit should be written");

    let snapshot = Snapshot::builder_for(table.table_root()).build(&engine)?;
    let (_, snapshot) = snapshot.checkpoint(&engine, None)?;
    assert_eq!(snapshot.version(), 2);
    delete_commit(&engine, table.table_root(), 1)?;
    delete_commit(&engine, table.table_root(), 2)?;
    let snapshot = Snapshot::builder_for(table.table_root()).build(&engine)?;
    assert_eq!(snapshot.log_segment().checkpoint_version, Some(2));
    let plan = snapshot
        .get_reachable_data_files_with_cutoff(&engine, cutoff_ms)?
        .build()?;
    let mut actual = execute_paths(&engine, Some(plan))?;
    actual.sort();
    actual.dedup();
    assert_eq!(
        actual,
        sorted(vec![
            "memory:///ab/deletion_vector_d2c639aa-8816-431a-aaf6-d3fe2512ff61.bin".to_owned(),
            "memory:///replaced.parquet".to_owned(),
        ])
    );
    Ok(())
}

#[rstest]
#[case::retained_at_cutoff(Some(0), true)]
#[case::expired_before_cutoff(Some(-1), false)]
#[case::missing_timestamp(None, false)]
#[tokio::test(flavor = "multi_thread")]
async fn checkpoint_tombstones_protect_removes_without_commit_json(
    #[case] timestamp_offset: Option<i64>,
    #[case] protected: bool,
) -> crate::Result<()> {
    let table = TestTableBuilder::new()
        .build()
        .expect("test table build should succeed");
    let store = table.store().clone();
    let cutoff_ms = future_now_ms();
    let remove = remove_action("removed.parquet", timestamp_offset.map(|o| cutoff_ms + o));
    add_commit(table.table_root(), store.as_ref(), 1, remove)
        .await
        .expect("Remove commit should be written");
    let engine = SyncEngine::new_with_store(store);
    let snapshot = Snapshot::builder_for(table.table_root()).build(&engine)?;
    let _ = snapshot.checkpoint(&engine, None)?;
    delete_commit(&engine, table.table_root(), 1)?;
    let snapshot = Snapshot::builder_for(table.table_root()).build(&engine)?;
    assert_eq!(snapshot.log_segment().checkpoint_version, Some(1));

    let plan = snapshot
        .get_reachable_data_files_with_cutoff(&engine, cutoff_ms)?
        .build()?;
    let expected = if protected {
        vec!["memory:///removed.parquet".to_owned()]
    } else {
        vec![]
    };
    assert_eq!(execute_paths(&engine, Some(plan))?, expected);
    Ok(())
}

#[tokio::test]
async fn without_checkpoint_reachable_removes_follow_deletion_timestamp() -> crate::Result<()> {
    let table = TestTableBuilder::new()
        .build()
        .expect("test table build should succeed");
    let store = table.store().clone();
    let cutoff_ms = future_now_ms();
    let commit = [
        remove_action("retained.parquet", Some(cutoff_ms)),
        remove_action("expired.parquet", Some(cutoff_ms - 1)),
        remove_action("missing-timestamp.parquet", None),
    ]
    .join("\n");
    add_commit(table.table_root(), store.as_ref(), 1, commit)
        .await
        .expect("Remove commit should be written");
    let engine = SyncEngine::new_with_store(store);
    let snapshot = Snapshot::builder_for(table.table_root()).build(&engine)?;
    assert_eq!(snapshot.log_segment().checkpoint_version, None);

    let plan = snapshot
        .get_reachable_data_files_with_cutoff(&engine, cutoff_ms)?
        .build()?;
    assert_eq!(
        execute_paths(&engine, Some(plan))?,
        vec!["memory:///retained.parquet".to_owned()]
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn reachable_combines_checkpoint_tombstones_with_commit_tail() -> crate::Result<()> {
    let table = TestTableBuilder::new()
        .with_features(FeatureSet::new().deletion_vectors())
        .build()
        .expect("test table build should succeed");
    let store = table.store().clone();
    let cutoff_ms = future_now_ms();
    add_commit(
        table.table_root(),
        store.as_ref(),
        1,
        remove_action("checkpointed.parquet", Some(cutoff_ms)),
    )
    .await
    .expect("checkpointed Remove commit should be written");
    let engine = SyncEngine::new_with_store(store.clone());
    let snapshot = Snapshot::builder_for(table.table_root()).build(&engine)?;
    let _ = snapshot.checkpoint(&engine, None)?;
    delete_commit(&engine, table.table_root(), 1)?;

    let dv = serde_json::json!({
        "storageType": "u",
        "pathOrInlineDv": "ab^-aqEH.-t@S}K{vb[*k^",
        "offset": 0,
        "sizeInBytes": 4,
        "cardinality": 1
    });
    let tail_add = serde_json::json!({
        "add": {
            "path": "tail-dv.parquet",
            "partitionValues": {},
            "size": 1,
            "modificationTime": 0,
            "dataChange": true,
            "deletionVector": dv
        }
    })
    .to_string();
    let tail_commit = [
        tail_add,
        remove_action("tail-retained.parquet", Some(cutoff_ms)),
        remove_action("tail-expired.parquet", Some(cutoff_ms - 1)),
    ]
    .join("\n");
    add_commit(table.table_root(), store.as_ref(), 2, tail_commit)
        .await
        .expect("tail commit should be written");
    // The expired Remove also expires its deletion vector.
    let tail_remove = serde_json::json!({
        "remove": {
            "path": "tail-dv.parquet",
            "partitionValues": {},
            "size": 1,
            "modificationTime": 0,
            "dataChange": true,
            "deletionTimestamp": cutoff_ms - 1,
            "deletionVector": dv
        }
    })
    .to_string();
    add_commit(table.table_root(), store.as_ref(), 3, tail_remove)
        .await
        .expect("tail DV Remove commit should be written");
    let snapshot = Snapshot::builder_for(table.table_root()).build(&engine)?;
    assert_eq!(snapshot.log_segment().checkpoint_version, Some(1));

    let plan = snapshot
        .get_reachable_data_files_with_cutoff(&engine, cutoff_ms)?
        .build()?;
    let mut actual = execute_paths(&engine, Some(plan))?;
    actual.sort();
    actual.dedup();
    assert_eq!(
        actual,
        sorted(vec![
            "memory:///checkpointed.parquet".to_owned(),
            "memory:///tail-retained.parquet".to_owned(),
        ])
    );
    Ok(())
}
