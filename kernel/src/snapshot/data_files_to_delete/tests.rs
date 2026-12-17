use std::time::{SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use rstest::rstest;
use test_utils::table_builder::{FeatureSet, LogState, TestTableBuilder};
use test_utils::{CATALOG_MANAGED_METADATA, add_commit, add_staged_commit, delta_path_for_version};

use super::*;
use crate::arrow::array::{Array as _, StringArray};
use crate::engine::sync::SyncEngine;
use crate::plans::ir::nodes::Operator;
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

#[cfg(feature = "adaptive-metadata-in-dev")]
#[test]
fn vacuum_plans_reject_adaptive_metadata_tables() -> crate::Result<()> {
    let (engine, table_root) =
        crate::unit_test_utils::adaptive_metadata_fixtures::setup_adaptive_metadata_table();
    let snapshot = Snapshot::builder_for(table_root.as_str()).build(&engine)?;
    let now_ms = future_now_ms();

    for mode in [
        DataFilesToDeleteMode::Full,
        DataFilesToDeleteMode::Lite {
            anchor_version: None,
        },
    ] {
        let options = DataFilesToDeleteOptions::new(now_ms, mode);
        test_utils::assert_result_error_with_message(
            snapshot.get_data_files_to_delete(&engine, &options),
            "do not support adaptive-metadata tables",
        );
    }
    test_utils::assert_result_error_with_message(
        snapshot.get_reachable_data_files(&engine, now_ms, Duration::ZERO),
        "do not support adaptive-metadata tables",
    );
    Ok(())
}

#[test]
fn full_listing_applies_mtime_cutoff_to_files_and_directories() -> crate::Result<()> {
    let cutoff_ms = 100;
    let listing = PlanBuilder::values(
        crate::plans::ir::nodes::LIST_FILES_SCHEMA.clone(),
        vec![
            vec![
                "memory:///table/old.parquet".into(),
                "old.parquet".into(),
                10_i64.into(),
                false.into(),
                (cutoff_ms - 1).into(),
            ],
            vec![
                "memory:///table/at-cutoff.parquet".into(),
                "at-cutoff.parquet".into(),
                10_i64.into(),
                false.into(),
                cutoff_ms.into(),
            ],
            vec![
                "memory:///table/recent.parquet".into(),
                "recent.parquet".into(),
                10_i64.into(),
                false.into(),
                (cutoff_ms + 1).into(),
            ],
            vec![
                "memory:///table/fresh-dir/recent.parquet".into(),
                "fresh-dir/recent.parquet".into(),
                10_i64.into(),
                false.into(),
                (cutoff_ms + 1).into(),
            ],
            vec![
                "memory:///table/fresh-dir/".into(),
                "fresh-dir/".into(),
                0_i64.into(),
                true.into(),
                (cutoff_ms + 1_000).into(),
            ],
            vec![
                "memory:///table/old-dir/".into(),
                "old-dir/".into(),
                0_i64.into(),
                true.into(),
                (cutoff_ms - 1).into(),
            ],
            vec![
                "memory:///table/_delta_log/".into(),
                "_delta_log/".into(),
                0_i64.into(),
                true.into(),
                0_i64.into(),
            ],
            vec![
                "memory:///table/_delta_log/a b.json".into(),
                "_delta_log/a b.json".into(),
                10_i64.into(),
                false.into(),
                0_i64.into(),
            ],
            vec![
                "memory:///table/_delta_log/_commits/".into(),
                "_delta_log/_commits/".into(),
                0_i64.into(),
                true.into(),
                0_i64.into(),
            ],
            vec![
                "memory:///table/_delta_log0/".into(),
                "_delta_log0/".into(),
                0_i64.into(),
                true.into(),
                0_i64.into(),
            ],
            vec![
                "memory:///table/".into(),
                "".into(),
                0_i64.into(),
                true.into(),
                0_i64.into(),
            ],
            vec![
                "memory:///table/".into(),
                "".into(),
                0_i64.into(),
                false.into(),
                0_i64.into(),
            ],
        ],
    )?;
    let (files, directories) = full_candidates_from_listing(listing, cutoff_ms, &[], true)?;
    let engine = SyncEngine::new();

    assert_eq!(
        execute_paths(&engine, Some(files.build()?))?,
        vec!["memory:///table/old.parquet".to_owned()]
    );
    assert_eq!(
        sorted(execute_paths(&engine, Some(directories.unwrap().build()?))?),
        sorted(vec!["memory:///table/old-dir/".to_owned()])
    );
    Ok(())
}

#[rstest]
#[case::no_partition(vec![], vec!["_change_data/part.parquet", "_delta_index/idx", "data/.nested"])]
#[case::partition(
    vec!["_part"],
    vec!["_change_data/part.parquet", "_delta_index/idx", "_part=1/old.parquet", "data/.nested"]
)]
#[case::physical_partition(
    vec!["_physical"],
    vec!["_change_data/part.parquet", "_delta_index/idx", "_physical=1/old.parquet", "data/.nested"]
)]
#[case::dot_partition(
    vec![".part"],
    vec!["_change_data/part.parquet", "_delta_index/idx", ".part=1/old.parquet", "data/.nested"]
)]
fn full_candidates_filter_root_hidden_paths(
    #[case] partitions: Vec<&str>,
    #[case] expected: Vec<&str>,
) -> crate::Result<()> {
    let paths = [
        "_delta_log/0.json",
        "_spark_metadata/file",
        ".tmp/file",
        "_SUCCESS",
        "_committed_1",
        "_change_data/part.parquet",
        "_delta_index/idx",
        "_part=1/old.parquet",
        "_physical=1/old.parquet",
        ".part=1/old.parquet",
        "data/.nested",
    ];
    let rows = paths
        .iter()
        .map(|path| {
            vec![
                format!("memory:///table/{path}").into(),
                (*path).into(),
                1_i64.into(),
                false.into(),
                0_i64.into(),
            ]
        })
        .collect();
    let listing = PlanBuilder::values(crate::plans::ir::nodes::LIST_FILES_SCHEMA.clone(), rows)?;
    let partitions = partitions
        .into_iter()
        .map(str::to_owned)
        .collect::<Vec<_>>();
    let (files, _) = full_candidates_from_listing(listing, 1, &partitions, false)?;
    let actual = sorted(execute_paths(&SyncEngine::new(), Some(files.build()?))?);
    let expected = sorted(
        expected
            .into_iter()
            .map(|path| format!("memory:///table/{path}"))
            .collect(),
    );
    assert_eq!(actual, expected);
    Ok(())
}

#[rstest]
#[case::special(
    "a b|[x]^\\%#?.parquet",
    "a%20b%7C%5Bx%5D%5E%5C%25%23%3F.parquet",
    false
)]
#[case::unicode("München.parquet", "M%C3%BCnchen.parquet", false)]
#[case::directory("a b/", "a%20b/", true)]
#[case::colon("a:b.parquet", "a:b.parquet", false)]
#[case::url_like("s3://bucket/victim/x.parquet", "s3://bucket/victim/x.parquet", false)]
fn full_candidates_encode_plain_listing_paths(
    #[case] raw: &str,
    #[case] encoded: &str,
    #[case] is_dir: bool,
) -> crate::Result<()> {
    let absolute = format!("memory:///table|x/{raw}");
    let listing = PlanBuilder::values(
        crate::plans::ir::nodes::LIST_FILES_SCHEMA.clone(),
        vec![vec![
            absolute.into(),
            raw.into(),
            1_i64.into(),
            is_dir.into(),
            0_i64.into(),
        ]],
    )?;
    let (files, directories) = full_candidates_from_listing(listing, 1, &[], true)?;
    let chosen = if is_dir { directories.unwrap() } else { files };
    let engine = SyncEngine::new();
    let batches = execute_plan(&engine, chosen.build()?)?;
    let batch = &batches[0];
    let absolute = batch
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    let relative = batch
        .column(1)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    assert_eq!(absolute.value(0), format!("memory:///table%7Cx/{encoded}"));
    assert_eq!(relative.value(0), encoded);
    Ok(())
}

#[test]
fn full_candidates_filter_before_encoding_the_listing() -> crate::Result<()> {
    let (files, directories) =
        full_candidates(Url::parse("memory:///table/").unwrap(), 100, &[], true)?;
    for builder in [files, directories.unwrap()] {
        let plan = builder.build()?;
        assert_eq!(plan.nodes.len(), 3);
        assert!(matches!(plan.nodes[0].op, Operator::ListFiles(_)));
        assert!(matches!(plan.nodes[1].op, Operator::Filter(_)));
        assert_eq!(plan.nodes[1].inputs, [0]);
        let Operator::Project(project) = &plan.nodes[2].op else {
            panic!("expected Project");
        };
        assert_eq!(plan.nodes[2].inputs, [1]);
        assert_eq!(
            project.expr.as_ref(),
            &Expr::struct_from([
                Expr::unary(
                    UnaryExpressionOp::UriEncodeFileLocation,
                    col!(ABSOLUTE_PATH)
                ),
                Expr::unary(
                    UnaryExpressionOp::UriEncodeFileLocation,
                    col!(RELATIVE_PATH)
                ),
            ])
        );
    }
    Ok(())
}

#[test]
fn full_candidates_absolute_anti_join_protects_scheme_like_paths() -> crate::Result<()> {
    let listing = PlanBuilder::values(
        crate::plans::ir::nodes::LIST_FILES_SCHEMA.clone(),
        vec![vec![
            "memory:///table/s3://a b/x.parquet".into(),
            "s3://a b/x.parquet".into(),
            1_i64.into(),
            false.into(),
            0_i64.into(),
        ]],
    )?;
    let (files, _) = full_candidates_from_listing(listing, 1, &[], true)?;
    let engine = SyncEngine::new();
    let batches = execute_plan(&engine, files.clone().build()?)?;
    let relative = batches[0]
        .column(1)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    assert_eq!(relative.value(0), "s3://a b/x.parquet");
    let reachable = PlanBuilder::values(
        REACHABLE_SCHEMA.clone(),
        vec![vec![
            "memory:///table/s3://a%20b/x.parquet".into(),
            "s3://a%20b/x.parquet".into(),
        ]],
    )?;
    let candidates = files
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
    assert!(execute_paths(&engine, Some(candidates.build()?))?.is_empty());
    Ok(())
}

#[test]
fn full_candidates_exclude_null_absolute_paths() -> crate::Result<()> {
    let schema = crate::schema::schema_ref! {
        nullable ABSOLUTE_PATH: STRING,
        nullable RELATIVE_PATH: STRING,
        nullable "size": LONG,
        nullable IS_DIR: BOOLEAN,
        nullable LAST_MODIFIED: LONG,
    };
    let listing = PlanBuilder::values(
        schema,
        vec![
            vec![
                Scalar::null(DataType::STRING),
                "bad-file".into(),
                1_i64.into(),
                false.into(),
                0_i64.into(),
            ],
            vec![
                Scalar::null(DataType::STRING),
                "bad-dir/".into(),
                0_i64.into(),
                true.into(),
                0_i64.into(),
            ],
            vec![
                "memory:///table/good".into(),
                "good".into(),
                1_i64.into(),
                false.into(),
                0_i64.into(),
            ],
            vec![
                "memory:///table/good-dir/".into(),
                "good-dir/".into(),
                0_i64.into(),
                true.into(),
                0_i64.into(),
            ],
        ],
    )?;
    let (files, directories) = full_candidates_from_listing(listing, 1, &[], true)?;
    let engine = SyncEngine::new();
    assert_eq!(
        execute_paths(&engine, Some(files.build()?))?,
        ["memory:///table/good"]
    );
    assert_eq!(
        execute_paths(&engine, Some(directories.unwrap().build()?))?,
        ["memory:///table/good-dir/"]
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn full_candidates_use_physical_partition_names() -> crate::Result<()> {
    // GIVEN: a mapped partition whose physical name differs from its logical name.
    let store = Arc::new(crate::object_store::memory::InMemory::new());
    let root = Url::parse("memory:///").unwrap();
    let schema = serde_json::from_str(concat!(
        r#"{"type":"struct","fields":[{"name":"_logical","type":"string","nullable":true,"#,
        r#""metadata":{"delta.columnMapping.id":1,"#,
        r#""delta.columnMapping.physicalName":"_physical"}}]}"#,
    ))
    .unwrap();
    test_utils::create_table(
        store.clone(),
        root.clone(),
        Arc::new(schema),
        &["_logical"],
        true,
        vec!["columnMapping"],
        vec!["columnMapping"],
    )
    .await
    .expect("mapped table should be created");
    let engine = SyncEngine::new_with_store(store);
    for path in [
        "_physical=1/old.parquet",
        "_logical=1/old.parquet",
        "normal.parquet",
    ] {
        let location = root.join(path).unwrap();
        engine
            .storage_handler()
            .put(&location, Bytes::from_static(b"x"), false)?;
    }
    let snapshot = Snapshot::builder_for(root.as_str()).build(&engine)?;
    let options = DataFilesToDeleteOptions::new(future_now_ms(), DataFilesToDeleteMode::Full)
        .with_deleted_file_retention(Duration::ZERO)
        .with_retention_safety_check(false);

    // WHEN: the FULL listing is filtered using physical partition names.
    let result = snapshot.get_data_files_to_delete(&engine, &options)?;
    let actual = sorted(execute_paths(&engine, result.plan)?);

    // THEN: the physical directory is included and the logical-name directory stays hidden.
    assert_eq!(
        actual,
        sorted(vec![
            "memory:///_physical=1/old.parquet".to_owned(),
            "memory:///normal.parquet".to_owned(),
        ])
    );
    Ok(())
}

#[rstest]
#[case::reject(true)]
#[case::allow(false)]
fn cleanup_retention_safety_is_default_on(#[case] check: bool) -> crate::Result<()> {
    let table = TestTableBuilder::new()
        .build()
        .expect("test table should build");
    let engine = SyncEngine::new_with_store(table.store().clone());
    let snapshot = Snapshot::builder_for(table.table_root()).build(&engine)?;
    let now = future_now_ms();
    let options = DataFilesToDeleteOptions::new(now, DataFilesToDeleteMode::Full)
        .with_deleted_file_retention(Duration::ZERO)
        .with_retention_safety_check(check);
    let result = snapshot.get_data_files_to_delete(&engine, &options);
    if check {
        let message = result.unwrap_err().to_string();
        assert!(message.contains("shorter than table retention"));
        assert!(message.contains("0ns"));
    } else {
        let plan = result?;
        assert_eq!(plan.cut_version, None);
        assert_eq!(plan.cutoff_ms, now);
        assert!(plan.plan.is_some());
    }
    let default_check = DataFilesToDeleteOptions::new(now, DataFilesToDeleteMode::Full)
        .with_deleted_file_retention(Duration::ZERO);
    assert!(
        snapshot
            .get_data_files_to_delete(&engine, &default_check)
            .is_err()
    );
    Ok(())
}

#[test]
fn full_does_not_resolve_cut_version_from_missing_commits() -> crate::Result<()> {
    // GIVEN: a latest snapshot backed by a checkpoint after its commit files are removed.
    let table = TestTableBuilder::new()
        .with_log_state(LogState::with_latest_version(1).with_checkpoint_at([1]))
        .build()
        .expect("test table should build");
    let engine = SyncEngine::new_with_store(table.store().clone());
    let snapshot = Snapshot::builder_for(table.table_root()).build(&engine)?;
    delete_commit(&engine, table.table_root(), 0)?;
    delete_commit(&engine, table.table_root(), 1)?;
    let options = DataFilesToDeleteOptions::new(future_now_ms(), DataFilesToDeleteMode::Full)
        .with_deleted_file_retention(Duration::ZERO)
        .with_retention_safety_check(false);

    // WHEN: FULL builds its plan without reading commit history for a cut version.
    let result = snapshot.get_data_files_to_delete(&engine, &options)?;

    // THEN: the listing plan exists and does not expose a cut version.
    assert!(result.plan.is_some());
    assert_eq!(result.cut_version, None);
    Ok(())
}

#[rstest]
#[case::default(false)]
#[case::included(true)]
#[tokio::test(flavor = "multi_thread")]
async fn full_candidates_include_directories_only_when_requested(
    #[case] include: bool,
) -> crate::Result<()> {
    let temp = tempfile::tempdir().map_err(KernelError::from)?;
    let root = Url::from_directory_path(temp.path()).unwrap();
    let store = Arc::new(crate::object_store::local::LocalFileSystem::new());
    let schema = serde_json::from_str(concat!(
        r#"{"type":"struct","fields":["#,
        r#"{"name":"id","type":"long","nullable":true,"metadata":{}}]}"#,
    ))
    .unwrap();
    test_utils::create_table(
        store,
        root.clone(),
        Arc::new(schema),
        &[],
        false,
        vec![],
        vec![],
    )
    .await
    .expect("test table should be created");
    std::fs::create_dir(temp.path().join("empty dir")).map_err(KernelError::from)?;
    let engine = SyncEngine::new();
    let snapshot = Snapshot::builder_for(root.as_str()).build(&engine)?;
    let options = DataFilesToDeleteOptions::new(future_now_ms(), DataFilesToDeleteMode::Full)
        .with_deleted_file_retention(Duration::ZERO)
        .with_retention_safety_check(false);
    let options = if include {
        options.with_include_directories(true)
    } else {
        options
    };
    let result = snapshot.get_data_files_to_delete(&engine, &options)?;
    let paths = execute_paths(&engine, result.plan)?;
    let directory = root.join("empty%20dir/").unwrap().to_string();
    assert_eq!(paths.contains(&directory), include);
    Ok(())
}

#[test]
fn full_candidates_obey_mtime_cutoff_and_protect_live_files() -> crate::Result<()> {
    let table = TestTableBuilder::new()
        .with_log_state(LogState::with_latest_version(1))
        .with_data(1, 1)
        .build()
        .expect("test table build should succeed");
    let engine = SyncEngine::new_with_store(table.store().clone());
    let orphan = Url::parse("memory:///orphan%20file.parquet").expect("orphan URL should be valid");
    engine
        .storage_handler()
        .put(&orphan, Bytes::from_static(b"orphan"), false)?;
    let nested_file =
        Url::parse("memory:///empty-dir/child.parquet").expect("nested file URL should be valid");
    engine
        .storage_handler()
        .put(&nested_file, Bytes::from_static(b"nested"), false)?;
    let orphan_mtime = engine.storage_handler().head(&orphan)?.last_modified;
    let nested_mtime = engine.storage_handler().head(&nested_file)?.last_modified;
    let snapshot = Snapshot::builder_for(table.table_root()).build(&engine)?;
    let retention = Duration::ZERO;
    let cutoff_at_files = orphan_mtime.min(nested_mtime);

    let at_cutoff = DataFilesToDeleteOptions::new(cutoff_at_files, DataFilesToDeleteMode::Full)
        .with_deleted_file_retention(retention)
        .with_retention_safety_check(false);
    assert_eq!(
        execute_paths(
            &engine,
            snapshot.get_data_files_to_delete(&engine, &at_cutoff)?.plan,
        )?,
        Vec::<String>::new()
    );

    let after_cutoff = DataFilesToDeleteOptions::new(
        orphan_mtime.max(nested_mtime).saturating_add(1),
        DataFilesToDeleteMode::Full,
    )
    .with_deleted_file_retention(retention)
    .with_retention_safety_check(false);
    assert_eq!(
        sorted(execute_paths(
            &engine,
            snapshot
                .get_data_files_to_delete(&engine, &after_cutoff)?
                .plan,
        )?),
        sorted(vec![orphan.to_string(), nested_file.to_string(),])
    );

    let historical = Snapshot::builder_for(table.table_root())
        .at_version(0)
        .build(&engine)?;
    assert!(
        historical
            .get_data_files_to_delete(&engine, &after_cutoff)
            .is_err()
    );
    Ok(())
}

#[rstest]
#[case::raw_colon("a:b.parquet")]
#[case::escaped_colon("a%3Ab.parquet")]
#[tokio::test(flavor = "multi_thread")]
async fn full_candidates_protect_special_character_live_files(
    #[case] colon_log_path: &str,
) -> crate::Result<()> {
    // GIVEN: live and orphan files under a root whose URI contains an escaped character.
    let store = Arc::new(crate::object_store::memory::InMemory::new());
    let root = Url::parse("memory:///table%7Cx/").unwrap();
    let schema = serde_json::from_str(concat!(
        r#"{"type":"struct","fields":["#,
        r#"{"name":"id","type":"long","nullable":true,"metadata":{}}]}"#,
    ))
    .unwrap();
    test_utils::create_table(
        store.clone(),
        root.clone(),
        Arc::new(schema),
        &[],
        false,
        vec![],
        vec![],
    )
    .await
    .expect("test table should be created");
    let engine = SyncEngine::new_with_store(store.clone());
    let names = [
        "space ",
        "pipe|",
        "percent%",
        "hash#",
        "question?",
        "München",
        "a:b",
        "sub/file",
    ];
    let absolute_slash_log = format!("{root}sub%2Ffile.parquet");
    let mut actions = Vec::new();
    let mut expected_orphans = Vec::new();
    for name in names {
        let live = format!("{name}.parquet");
        let orphan = format!("orphan-{name}.parquet");
        let live_encoded = crate::path_encoding::uri_encode_path(&live);
        let orphan_encoded = crate::path_encoding::uri_encode_path(&orphan);
        let live_url = Url::parse(&format!("{root}{live_encoded}")).unwrap();
        let orphan_url = Url::parse(&format!("{root}{orphan_encoded}")).unwrap();
        engine
            .storage_handler()
            .put(&live_url, Bytes::from_static(b"live"), false)?;
        engine
            .storage_handler()
            .put(&orphan_url, Bytes::from_static(b"orphan"), false)?;
        expected_orphans.push(format!("{root}{orphan_encoded}"));
        let log_path = if name == "a:b" {
            colon_log_path
        } else if name == "sub/file" {
            absolute_slash_log.as_str()
        } else {
            live_encoded.as_ref()
        };
        actions.push(
            serde_json::json!({"add": {
                "path": log_path,
                "partitionValues": {},
                "size": 4,
                "modificationTime": 0,
                "dataChange": true
            }})
            .to_string(),
        );
    }
    add_commit(root.as_str(), store.as_ref(), 1, actions.join("\n"))
        .await
        .expect("action commit should be written");
    let snapshot = Snapshot::builder_for(root.as_str()).build(&engine)?;
    let options = DataFilesToDeleteOptions::new(future_now_ms(), DataFilesToDeleteMode::Full)
        .with_deleted_file_retention(Duration::ZERO)
        .with_retention_safety_check(false);

    // WHEN: FULL computes candidates against the live Delta log.
    let candidates = execute_paths(
        &engine,
        snapshot.get_data_files_to_delete(&engine, &options)?.plan,
    )?;

    // THEN: only the canonically encoded orphan paths are returned.
    assert_eq!(sorted(candidates), sorted(expected_orphans));
    Ok(())
}

#[rstest]
#[case::same("s3://bucket/table/live.parquet", false)]
#[case::host_case("S3://Bucket/table/live.parquet", false)]
#[case::scheme_alias("s3a://bucket/table/live.parquet", true)]
#[tokio::test(flavor = "multi_thread")]
async fn full_protects_live_absolute_adds(
    #[case] action_path: &str,
    #[case] expect_error: bool,
) -> crate::Result<()> {
    let store = Arc::new(crate::object_store::memory::InMemory::new());
    let root = Url::parse("s3://bucket/table/").unwrap();
    let schema = serde_json::from_str(concat!(
        r#"{"type":"struct","fields":["#,
        r#"{"name":"id","type":"long","nullable":true,"metadata":{}}]}"#,
    ))
    .unwrap();
    test_utils::create_table(
        store.clone(),
        root.clone(),
        Arc::new(schema),
        &[],
        false,
        vec![],
        vec![],
    )
    .await
    .expect("test table should be created");
    let add = serde_json::json!({"add": {
        "path": action_path, "partitionValues": {}, "size": 1,
        "modificationTime": 0, "dataChange": true
    }})
    .to_string();
    add_commit(root.as_str(), store.as_ref(), 1, add)
        .await
        .expect("commit should be written");
    let engine = SyncEngine::new_with_store(store);
    for name in ["live.parquet", "orphan.parquet"] {
        engine
            .storage_handler()
            .put(&root.join(name).unwrap(), Bytes::from_static(b"x"), false)?;
    }
    let snapshot = Snapshot::builder_for(root.as_str()).build(&engine)?;
    let options = DataFilesToDeleteOptions::new(future_now_ms(), DataFilesToDeleteMode::Full)
        .with_deleted_file_retention(Duration::ZERO)
        .with_retention_safety_check(false);
    let plan = snapshot.get_data_files_to_delete(&engine, &options)?.plan;
    let result = execute_paths(&engine, plan);
    if expect_error {
        assert!(result.unwrap_err().to_string().contains("different scheme"));
    } else {
        assert_eq!(result?, ["s3://bucket/table/orphan.parquet"]);
    }
    Ok(())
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

#[rstest]
#[case::without_checkpoint(false)]
#[case::with_checkpoint(true)]
#[tokio::test(flavor = "multi_thread")]
async fn lite_candidates_age_filter_removes_from_raw_commits(
    #[case] with_checkpoint: bool,
) -> crate::Result<()> {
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
    if with_checkpoint {
        let snapshot = Snapshot::builder_for(table.table_root()).build(&engine)?;
        let _ = snapshot.checkpoint(&engine, None)?;
    }
    let snapshot = Snapshot::builder_for(table.table_root()).build(&engine)?;
    assert_eq!(
        snapshot.log_segment().checkpoint_version,
        with_checkpoint.then_some(1)
    );
    let options = DataFilesToDeleteOptions::new(
        cutoff_ms,
        DataFilesToDeleteMode::Lite {
            anchor_version: None,
        },
    )
    .with_deleted_file_retention(Duration::ZERO)
    .with_retention_safety_check(false);

    assert_eq!(
        sorted(execute_paths(
            &engine,
            snapshot.get_data_files_to_delete(&engine, &options)?.plan,
        )?),
        sorted(vec![
            "memory:///expired.parquet".to_owned(),
            "memory:///missing-timestamp.parquet".to_owned(),
        ])
    );
    Ok(())
}

#[tokio::test]
async fn lite_candidates_use_remove_actions_after_anchor() -> crate::Result<()> {
    let table = TestTableBuilder::new()
        .build()
        .expect("test table build should succeed");
    let store = table.store().clone();
    let commit = serde_json::json!({
        "remove": {
            "path": "old%20file.parquet",
            "partitionValues": {},
            "size": 1,
            "modificationTime": 0,
            "dataChange": true
        }
    })
    .to_string();
    add_commit(table.table_root(), store.as_ref(), 1, commit.to_owned())
        .await
        .expect("remove commit should be written");
    let engine = SyncEngine::new_with_store(store);
    let snapshot = Snapshot::builder_for(table.table_root()).build(&engine)?;
    let now_ms = future_now_ms();
    let options = DataFilesToDeleteOptions::new(
        now_ms,
        DataFilesToDeleteMode::Lite {
            anchor_version: None,
        },
    )
    .with_deleted_file_retention(Duration::ZERO)
    .with_retention_safety_check(false);

    assert_eq!(
        execute_paths(
            &engine,
            snapshot.get_data_files_to_delete(&engine, &options)?.plan,
        )?,
        vec!["memory:///old%20file.parquet".to_owned()]
    );

    let anchored = DataFilesToDeleteOptions::new(
        now_ms,
        DataFilesToDeleteMode::Lite {
            anchor_version: Some(1),
        },
    )
    .with_deleted_file_retention(Duration::ZERO)
    .with_retention_safety_check(false);
    assert!(
        snapshot
            .get_data_files_to_delete(&engine, &anchored)?
            .plan
            .is_none()
    );
    let future_anchor = DataFilesToDeleteOptions::new(
        now_ms,
        DataFilesToDeleteMode::Lite {
            anchor_version: Some(2),
        },
    )
    .with_deleted_file_retention(Duration::ZERO)
    .with_retention_safety_check(false);
    assert!(
        snapshot
            .get_data_files_to_delete(&engine, &future_anchor)?
            .plan
            .is_none()
    );
    Ok(())
}

#[tokio::test]
async fn full_protects_window_remove_dvs_but_not_cdc() -> crate::Result<()> {
    let table = TestTableBuilder::new()
        .with_log_state(LogState::with_latest_version(1))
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
    let root = Url::parse(table.table_root()).expect("table root should be valid");
    let dv_add_path = "ab/deletion_vector_d2c639aa-8816-431a-aaf6-d3fe2512ff61.bin";
    let dv_live_path = "ef/deletion_vector_d2c639aa-8816-431a-aaf6-d3fe2512ff61.bin";
    let dv_remove_path = "cd/deletion_vector_d2c639aa-8816-431a-aaf6-d3fe2512ff61.bin";
    for path in [
        "data-2.parquet",
        "live-dv-data.parquet",
        dv_add_path,
        dv_live_path,
        dv_remove_path,
        "cdc-3.parquet",
        "orphan.parquet",
    ] {
        let url = root.join(path).expect("test file URL should be valid");
        engine
            .storage_handler()
            .put(&url, Bytes::from_static(b"test file"), false)?;
    }

    let now_ms = future_now_ms();
    let add_dv = serde_json::json!({
        "storageType": "u",
        "pathOrInlineDv": "ab^-aqEH.-t@S}K{vb[*k^",
        "offset": 0,
        "sizeInBytes": 4,
        "cardinality": 1
    });
    let live_dv = serde_json::json!({
        "storageType": "u",
        "pathOrInlineDv": "ef^-aqEH.-t@S}K{vb[*k^",
        "offset": 0,
        "sizeInBytes": 4,
        "cardinality": 1
    });
    let remove_dv = serde_json::json!({
        "storageType": "u",
        "pathOrInlineDv": "cd^-aqEH.-t@S}K{vb[*k^",
        "offset": 0,
        "sizeInBytes": 4,
        "cardinality": 1
    });
    let add_actions = [
        serde_json::json!({
            "commitInfo": {
                "timestamp": now_ms.saturating_add(3_600_000),
                "inCommitTimestamp": now_ms.saturating_add(3_600_000)
            }
        })
        .to_string(),
        serde_json::json!({
            "add": {
                "path": "data-2.parquet",
                "partitionValues": {},
                "size": 1,
                "modificationTime": 0,
                "dataChange": true,
                "deletionVector": add_dv
            }
        })
        .to_string(),
        serde_json::json!({
            "add": {
                "path": "live-dv-data.parquet",
                "partitionValues": {},
                "size": 1,
                "modificationTime": 0,
                "dataChange": true,
                "deletionVector": live_dv
            }
        })
        .to_string(),
    ]
    .join("\n");
    add_commit(table.table_root(), store.as_ref(), 2, add_actions)
        .await
        .expect("add-with-DV commit should be written");
    let remove_commit = [
        serde_json::json!({
            "commitInfo": {
                "timestamp": now_ms.saturating_add(7_200_000),
                "inCommitTimestamp": now_ms.saturating_add(7_200_000)
            }
        })
        .to_string(),
        serde_json::json!({
            "remove": {
                "path": "data-2.parquet",
                "partitionValues": {},
                "size": 1,
                "modificationTime": 0,
                "dataChange": true,
                "deletionTimestamp": now_ms,
                "extendedFileMetadata": true,
                "deletionVector": remove_dv
            }
        })
        .to_string(),
        serde_json::json!({"cdc": {"path": "cdc-3.parquet"}}).to_string(),
    ]
    .join("\n");
    add_commit(table.table_root(), store.as_ref(), 3, remove_commit)
        .await
        .expect("remove-and-CDC commit should be written");

    let snapshot = Snapshot::builder_for(table.table_root()).build(&engine)?;
    let options = DataFilesToDeleteOptions::new(now_ms, DataFilesToDeleteMode::Full)
        .with_deleted_file_retention(Duration::ZERO)
        .with_retention_safety_check(false);
    let mut actual = execute_paths(
        &engine,
        snapshot.get_data_files_to_delete(&engine, &options)?.plan,
    )?;
    actual.sort();
    assert_eq!(
        actual,
        vec![
            "memory:///cdc-3.parquet".to_owned(),
            "memory:///orphan.parquet".to_owned(),
        ]
    );
    Ok(())
}

#[test]
fn full_protects_live_adds_replayed_from_v2_sidecars() -> crate::Result<()> {
    let table = TestTableBuilder::new()
        .with_log_state(
            LogState::with_latest_version(2)
                .with_checkpoint_at([1])
                .with_sidecars_if_enabled(Some(1)),
        )
        .with_features(FeatureSet::new().v2_checkpoint())
        .build()
        .expect("V2 sidecar table build should succeed");
    let engine = SyncEngine::new_with_store(table.store().clone());
    let orphan = Url::parse("memory:///orphan.parquet").expect("orphan URL should be valid");
    engine
        .storage_handler()
        .put(&orphan, Bytes::from_static(b"orphan"), false)?;
    let snapshot = Snapshot::builder_for(table.table_root()).build(&engine)?;
    let options = DataFilesToDeleteOptions::new(future_now_ms(), DataFilesToDeleteMode::Full)
        .with_deleted_file_retention(Duration::ZERO)
        .with_retention_safety_check(false);

    assert_eq!(
        execute_paths(
            &engine,
            snapshot.get_data_files_to_delete(&engine, &options)?.plan,
        )?,
        vec![orphan.to_string()]
    );
    Ok(())
}

#[tokio::test]
async fn full_protects_readded_paths_but_not_removes_at_the_cut() -> crate::Result<()> {
    let table = TestTableBuilder::new()
        .with_log_state(LogState::with_latest_version(1))
        .build()
        .expect("test table build should succeed");
    let store = table.store().clone();
    let engine = SyncEngine::new_with_store(store.clone());
    let root = Url::parse(table.table_root()).expect("table root should be valid");
    for path in ["reuse.parquet", "removed-old.parquet", "orphan.parquet"] {
        let url = root.join(path).expect("test file URL should be valid");
        engine
            .storage_handler()
            .put(&url, Bytes::from_static(b"test file"), false)?;
    }

    let remove_commit = [
        serde_json::json!({
            "remove": {
                "path": "reuse.parquet",
                "partitionValues": {},
                "size": 1,
                "modificationTime": 0,
                "dataChange": true
            }
        })
        .to_string(),
        serde_json::json!({
            "remove": {
                "path": "removed-old.parquet",
                "partitionValues": {},
                "size": 1,
                "modificationTime": 0,
                "dataChange": true
            }
        })
        .to_string(),
    ]
    .join("\n");
    add_commit(table.table_root(), store.as_ref(), 2, remove_commit)
        .await
        .expect("remove commit should be written");
    add_commit(
        table.table_root(),
        store.as_ref(),
        3,
        serde_json::json!({"commitInfo": {"timestamp": 0}}).to_string(),
    )
    .await
    .expect("empty commit-info version should be written");
    add_commit(
        table.table_root(),
        store.as_ref(),
        4,
        serde_json::json!({
            "add": {
                "path": "reuse.parquet",
                "partitionValues": {},
                "size": 1,
                "modificationTime": 0,
                "dataChange": true
            }
        })
        .to_string(),
    )
    .await
    .expect("re-add commit should be written");

    let snapshot = Snapshot::builder_for(table.table_root()).build(&engine)?;
    let options = DataFilesToDeleteOptions::new(future_now_ms(), DataFilesToDeleteMode::Full)
        .with_deleted_file_retention(Duration::ZERO)
        .with_retention_safety_check(false);
    let mut actual = execute_paths(
        &engine,
        snapshot.get_data_files_to_delete(&engine, &options)?.plan,
    )?;
    actual.sort();
    let mut expected = vec![
        "memory:///orphan.parquet".to_owned(),
        "memory:///removed-old.parquet".to_owned(),
    ];
    expected.sort();
    assert_eq!(actual, expected);
    Ok(())
}

#[tokio::test]
async fn lite_candidates_include_remove_dv_and_cdc_paths() -> crate::Result<()> {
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
    let now_ms = future_now_ms();
    let version_one_timestamp = now_ms.saturating_sub(10_000);
    let version_two_timestamp = now_ms.saturating_sub(5_000);
    let remove_dv = serde_json::json!({
        "storageType": "u",
        "pathOrInlineDv": "ab^-aqEH.-t@S}K{vb[*k^",
        "offset": 0,
        "sizeInBytes": 4,
        "cardinality": 1
    });
    let first_commit = [
        serde_json::json!({
            "commitInfo": {
                "timestamp": version_one_timestamp,
                "inCommitTimestamp": version_one_timestamp
            }
        })
        .to_string(),
        serde_json::json!({
            "remove": {
                "path": "old%20file.parquet",
                "partitionValues": {},
                "size": 1,
                "modificationTime": 0,
                "dataChange": true,
                "deletionVector": remove_dv
            }
        })
        .to_string(),
        serde_json::json!({
            "remove": {
                "path": "s3://external/data.parquet",
                "partitionValues": {},
                "size": 1,
                "modificationTime": 0,
                "dataChange": true
            }
        })
        .to_string(),
        serde_json::json!({
            "remove": {
                "path": "s3://external/live.parquet",
                "partitionValues": {},
                "size": 1,
                "modificationTime": 0,
                "dataChange": true
            }
        })
        .to_string(),
        serde_json::json!({"cdc": {"path": "old-cdc.parquet"}}).to_string(),
    ]
    .join("\n");
    add_commit(table.table_root(), store.as_ref(), 1, first_commit)
        .await
        .expect("first LITE commit should be written");
    let second_commit = [
        serde_json::json!({
            "commitInfo": {
                "timestamp": version_two_timestamp,
                "inCommitTimestamp": version_two_timestamp
            }
        })
        .to_string(),
        serde_json::json!({
            "add": {
                "path": "s3://external/live.parquet",
                "partitionValues": {},
                "size": 1,
                "modificationTime": 0,
                "dataChange": true
            }
        })
        .to_string(),
        serde_json::json!({"cdc": {"path": "cut-cdc.parquet"}}).to_string(),
    ]
    .join("\n");
    add_commit(table.table_root(), store.as_ref(), 2, second_commit)
        .await
        .expect("second LITE commit should be written");

    let snapshot = Snapshot::builder_for(table.table_root()).build(&engine)?;
    let options = DataFilesToDeleteOptions::new(
        now_ms,
        DataFilesToDeleteMode::Lite {
            anchor_version: None,
        },
    )
    .with_deleted_file_retention(Duration::ZERO)
    .with_retention_safety_check(false);
    let plan = snapshot
        .get_data_files_to_delete(&engine, &options)?
        .plan
        .expect("LITE has a nonempty commit range");
    assert!(
        !plan
            .nodes
            .iter()
            .any(|node| matches!(&node.op, Operator::ListFiles(_)))
    );
    let mut paths = execute_paths(&engine, Some(plan))?;
    paths.sort();
    let mut expected = vec![
        "memory:///ab/deletion_vector_d2c639aa-8816-431a-aaf6-d3fe2512ff61.bin".to_owned(),
        "memory:///old%20file.parquet".to_owned(),
        "memory:///old-cdc.parquet".to_owned(),
        "memory:///cut-cdc.parquet".to_owned(),
    ];
    expected.sort();
    assert_eq!(paths, expected);

    let after_version_one = DataFilesToDeleteOptions::new(
        now_ms,
        DataFilesToDeleteMode::Lite {
            anchor_version: Some(1),
        },
    )
    .with_deleted_file_retention(Duration::ZERO)
    .with_retention_safety_check(false);
    assert_eq!(
        execute_paths(
            &engine,
            snapshot
                .get_data_files_to_delete(&engine, &after_version_one)?
                .plan,
        )?,
        vec!["memory:///cut-cdc.parquet".to_owned()]
    );

    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn lite_excludes_external_and_sibling_removes() -> crate::Result<()> {
    let store = Arc::new(crate::object_store::memory::InMemory::new());
    let root = Url::parse("memory:///table/").unwrap();
    let schema = serde_json::from_str(concat!(
        r#"{"type":"struct","fields":["#,
        r#"{"name":"id","type":"long","nullable":true,"metadata":{}}]}"#,
    ))
    .unwrap();
    test_utils::create_table(
        store.clone(),
        root.clone(),
        Arc::new(schema),
        &[],
        false,
        vec![],
        vec![],
    )
    .await
    .expect("test table should be created");
    let commit = [
        remove_action("s3://external/data.parquet", None),
        remove_action("../sibling/x.parquet", None),
        remove_action("inside.parquet", None),
    ]
    .join("\n");
    add_commit(root.as_str(), store.as_ref(), 1, commit)
        .await
        .expect("commit should be written");
    let engine = SyncEngine::new_with_store(store);
    let snapshot = Snapshot::builder_for(root.as_str()).build(&engine)?;
    let options = DataFilesToDeleteOptions::new(
        future_now_ms(),
        DataFilesToDeleteMode::Lite {
            anchor_version: None,
        },
    )
    .with_deleted_file_retention(Duration::ZERO)
    .with_retention_safety_check(false);
    let result = snapshot.get_data_files_to_delete(&engine, &options)?;
    assert_eq!(result.cut_version, Some(1));
    assert_eq!(
        execute_paths(&engine, result.plan)?,
        ["memory:///table/inside.parquet"]
    );
    Ok(())
}

#[tokio::test]
async fn lite_includes_catalog_ratified_staged_commit_paths() -> crate::Result<()> {
    let table_root = Url::parse("memory:///").expect("table root should be valid");
    let store: Arc<crate::object_store::DynObjectStore> =
        Arc::new(crate::object_store::memory::InMemory::new());
    let engine = SyncEngine::new_with_store(store.clone());
    add_commit(
        table_root.as_str(),
        store.as_ref(),
        0,
        CATALOG_MANAGED_METADATA.to_owned(),
    )
    .await
    .expect("catalog-managed create commit should be written");

    let now_ms = future_now_ms();
    let staged_commit = [
        serde_json::json!({
            "commitInfo": {
                "timestamp": now_ms.saturating_sub(1_000),
                "inCommitTimestamp": now_ms.saturating_sub(1_000),
                "txnId": "test-txn-1"
            }
        })
        .to_string(),
        serde_json::json!({
            "remove": {
                "path": "staged-removed.parquet",
                "partitionValues": {},
                "size": 1,
                "modificationTime": 0,
                "dataChange": true
            }
        })
        .to_string(),
    ]
    .join("\n");
    let staged_path = add_staged_commit(table_root.as_str(), store.as_ref(), 1, staged_commit)
        .await
        .expect("ratified staged commit should be written");
    let staged_url = table_root
        .join(staged_path.as_ref())
        .expect("staged commit URL should be valid");
    let staged_log_path = LogPath::try_new(engine.storage_handler().head(&staged_url)?)?;
    let snapshot = Snapshot::builder_for(table_root.as_str())
        .with_log_tail(vec![staged_log_path])
        .with_max_catalog_version(1)
        .build(&engine)?;
    let options = DataFilesToDeleteOptions::new(
        now_ms,
        DataFilesToDeleteMode::Lite {
            anchor_version: None,
        },
    )
    .with_deleted_file_retention(Duration::ZERO)
    .with_retention_safety_check(false);

    assert_eq!(
        execute_paths(
            &engine,
            snapshot.get_data_files_to_delete(&engine, &options)?.plan,
        )?,
        vec!["memory:///staged-removed.parquet".to_owned()]
    );
    Ok(())
}

#[test]
fn lite_fails_closed_when_anchor_history_is_missing() -> crate::Result<()> {
    let table = TestTableBuilder::new()
        .with_log_state(
            LogState::with_latest_version(2)
                .with_checkpoint_at([1])
                .with_cleanup_commits_before(1),
        )
        .build()
        .expect("test table build should succeed");
    let engine = SyncEngine::new_with_store(table.store().clone());
    let snapshot = Snapshot::builder_for(table.table_root()).build(&engine)?;
    let options = DataFilesToDeleteOptions::new(
        future_now_ms(),
        DataFilesToDeleteMode::Lite {
            anchor_version: None,
        },
    )
    .with_deleted_file_retention(Duration::ZERO)
    .with_retention_safety_check(false);

    assert!(
        snapshot
            .get_data_files_to_delete(&engine, &options)
            .is_err()
    );
    Ok(())
}
