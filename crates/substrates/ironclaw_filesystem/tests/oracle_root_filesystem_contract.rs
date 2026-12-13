//! Behavioral contract for [`OracleRootFilesystem`] against a live Oracle AI
//! Database.
//!
//! Runs when `IRONORACLAW_TEST_ORACLE_CONNECT` names a reachable database
//! (Easy Connect, e.g. `localhost:1521/FREEPDB1`); credentials come from
//! `IRONORACLAW_TEST_ORACLE_USER` / `IRONORACLAW_TEST_ORACLE_PASSWORD` and
//! default to the `scripts/setup-oracle.sh` account. Without the variable each
//! test returns early, mirroring how the Postgres legs skip without a database.
//! Every test writes under its own `/tenants/oracletest_<uuid>` prefix.

use std::collections::BTreeMap;
use std::sync::Arc;

use ironclaw_filesystem::{
    AtomicSubtreeEntry, CasExpectation, Entry, FileType, FilesystemError, Filter, IndexKey,
    IndexKind, IndexName, IndexSpec, IndexValue, OracleConnectConfig, OracleConnectionPool,
    OracleRootFilesystem, OrderedPage, OrderedQueryCursor, Page, RecordKind, RecordVersion,
    RootFilesystem, SeqNo, SortDirection,
};
use ironclaw_host_api::path::VirtualPath;

async fn oracle_root() -> Option<(Arc<OracleRootFilesystem>, String)> {
    let connect_string = std::env::var("IRONORACLAW_TEST_ORACLE_CONNECT").ok()?;
    let config = OracleConnectConfig {
        username: std::env::var("IRONORACLAW_TEST_ORACLE_USER")
            .unwrap_or_else(|_| "ironoraclaw".to_string()),
        password: std::env::var("IRONORACLAW_TEST_ORACLE_PASSWORD")
            .unwrap_or_else(|_| "IronOraClaw2026".to_string()),
        connect_string,
        max_connections: 8,
    };
    let pool = OracleConnectionPool::connect(config)
        .await
        .expect("connect to the Oracle test database");
    let fs = OracleRootFilesystem::new(pool);
    fs.run_migrations().await.expect("oracle migrations");
    let prefix = format!("/tenants/oracletest_{}", uuid::Uuid::new_v4().simple());
    Some((Arc::new(fs), prefix))
}

fn vpath(prefix: &str, leaf: &str) -> VirtualPath {
    VirtualPath::new(format!("{prefix}/{leaf}")).unwrap()
}

fn key(name: &str) -> IndexKey {
    IndexKey::new(name).unwrap()
}

fn record(fields: &[(&str, IndexValue)]) -> Entry {
    let mut entry = Entry::record(
        RecordKind::new("oracle_test").unwrap(),
        &serde_json::json!({"fields": fields.len()}),
    )
    .unwrap();
    for (name, value) in fields {
        entry = entry.with_indexed(key(name), value.clone());
    }
    entry
}

fn embedding_bytes(values: &[f32]) -> Vec<u8> {
    values.iter().flat_map(|v| v.to_le_bytes()).collect()
}

#[tokio::test]
async fn oracle_reads_writes_stats_lists_and_deletes() {
    let Some((fs, prefix)) = oracle_root().await else {
        return;
    };
    let file = vpath(&prefix, "docs/readme.md");
    fs.write_file(&file, b"hello oracle").await.unwrap();
    fs.write_file(&vpath(&prefix, "docs/nested/deep.txt"), b"deep")
        .await
        .unwrap();
    fs.write_file(&vpath(&prefix, "empty.bin"), b"")
        .await
        .unwrap();

    assert_eq!(fs.read_file(&file).await.unwrap(), b"hello oracle");
    assert_eq!(
        fs.read_file(&vpath(&prefix, "empty.bin")).await.unwrap(),
        b""
    );
    let stat = fs.stat(&file).await.unwrap();
    assert_eq!(stat.file_type, FileType::File);
    assert_eq!(stat.len, 12);
    assert!(stat.modified.is_some());
    let docs = fs.stat(&vpath(&prefix, "docs")).await.unwrap();
    assert_eq!(docs.file_type, FileType::Directory);

    let listing = fs.list_dir(&vpath(&prefix, "docs")).await.unwrap();
    let names: Vec<_> = listing
        .iter()
        .map(|e| (e.name.as_str(), e.file_type))
        .collect();
    assert_eq!(
        names,
        vec![
            ("nested", FileType::Directory),
            ("readme.md", FileType::File)
        ]
    );
    assert_eq!(
        fs.read_file_bounded(&file, 5).await.unwrap(),
        None,
        "bounded read refuses oversize bodies"
    );

    fs.delete(&vpath(&prefix, "docs")).await.unwrap();
    assert!(matches!(
        fs.stat(&file).await,
        Err(FilesystemError::NotFound { .. })
    ));
    assert!(matches!(
        fs.delete(&vpath(&prefix, "docs")).await,
        Err(FilesystemError::NotFound { .. })
    ));
    fs.delete(&VirtualPath::new(prefix).unwrap()).await.unwrap();
}

#[tokio::test]
async fn oracle_cas_put_follows_the_version_contract() {
    let Some((fs, prefix)) = oracle_root().await else {
        return;
    };
    let path = vpath(&prefix, "record.json");
    let first = fs
        .put(
            &path,
            record(&[("scope", IndexValue::Text("a".into()))]),
            CasExpectation::Absent,
        )
        .await
        .unwrap();
    assert_eq!(first, RecordVersion::from_backend(1));
    assert!(matches!(
        fs.put(&path, Entry::bytes(b"x".to_vec()), CasExpectation::Absent)
            .await,
        Err(FilesystemError::VersionMismatch { found: Some(found), .. }) if found == first
    ));
    let second = fs
        .put(
            &path,
            record(&[("scope", IndexValue::Text("b".into()))]),
            CasExpectation::Version(first),
        )
        .await
        .unwrap();
    assert_eq!(second, first.next());
    assert!(matches!(
        fs.put(&path, Entry::bytes(Vec::new()), CasExpectation::Version(first))
            .await,
        Err(FilesystemError::VersionMismatch { expected: Some(e), found: Some(f), .. })
            if e == first && f == second
    ));
    let third = fs
        .put(&path, Entry::bytes(b"any".to_vec()), CasExpectation::Any)
        .await
        .unwrap();
    assert_eq!(third, second.next());
    let read = fs.get(&path).await.unwrap().unwrap();
    assert_eq!(read.version, third);
    assert_eq!(read.entry.body, b"any");
    assert!(read.entry.indexed.is_empty());

    // Directory invariant: no file where a directory (explicit or implied) is.
    fs.write_file(&vpath(&prefix, "dir/child"), b"c")
        .await
        .unwrap();
    assert!(
        fs.put(
            &vpath(&prefix, "dir"),
            Entry::bytes(Vec::new()),
            CasExpectation::Any
        )
        .await
        .is_err()
    );

    // Guarded delete.
    assert!(matches!(
        fs.delete_if_version(&path, second).await,
        Err(FilesystemError::VersionMismatch { .. })
    ));
    fs.delete_if_version(&path, third).await.unwrap();
    assert!(matches!(
        fs.delete_if_version(&path, third).await,
        Err(FilesystemError::NotFound { .. })
    ));
    fs.delete(&VirtualPath::new(prefix).unwrap()).await.unwrap();
}

#[tokio::test]
async fn oracle_concurrent_cas_writers_never_lose_an_update() {
    let Some((fs, prefix)) = oracle_root().await else {
        return;
    };
    let path = vpath(&prefix, "counter");
    fs.put(&path, Entry::bytes(b"0".to_vec()), CasExpectation::Absent)
        .await
        .unwrap();
    let mut tasks = Vec::new();
    for _ in 0..8 {
        let fs = Arc::clone(&fs);
        let path = path.clone();
        tasks.push(tokio::spawn(async move {
            for _ in 0..5 {
                loop {
                    let current = fs.get(&path).await.unwrap().unwrap();
                    let value: u64 = String::from_utf8(current.entry.body)
                        .unwrap()
                        .parse()
                        .unwrap();
                    let next = Entry::bytes((value + 1).to_string().into_bytes());
                    match fs
                        .put(&path, next, CasExpectation::Version(current.version))
                        .await
                    {
                        Ok(_) => break,
                        Err(
                            FilesystemError::VersionMismatch { .. }
                            | FilesystemError::BackendBusy { .. },
                        ) => continue,
                        Err(other) => panic!("unexpected CAS error: {other:?}"),
                    }
                }
            }
        }));
    }
    for task in tasks {
        task.await.unwrap();
    }
    assert_eq!(fs.read_file(&path).await.unwrap(), b"40");
    fs.delete(&VirtualPath::new(prefix).unwrap()).await.unwrap();
}

#[tokio::test]
async fn oracle_create_subtree_atomic_is_all_or_nothing() {
    let Some((fs, prefix)) = oracle_root().await else {
        return;
    };
    let subtree = vpath(&prefix, "attachments/m1");
    let versions = fs
        .create_subtree_atomic(
            &subtree,
            vec![
                AtomicSubtreeEntry {
                    path: vpath(&prefix, "attachments/m1/0.txt"),
                    entry: Entry::bytes(b"alpha".to_vec()),
                },
                AtomicSubtreeEntry {
                    path: vpath(&prefix, "attachments/m1/1.txt"),
                    entry: Entry::bytes(b"beta".to_vec()),
                },
            ],
        )
        .await
        .unwrap();
    assert_eq!(versions.len(), 2);
    let error = fs
        .create_subtree_atomic(
            &subtree,
            vec![AtomicSubtreeEntry {
                path: vpath(&prefix, "attachments/m1/2.txt"),
                entry: Entry::bytes(b"gamma".to_vec()),
            }],
        )
        .await
        .unwrap_err();
    assert!(matches!(error, FilesystemError::VersionMismatch { .. }));
    assert!(
        fs.get(&vpath(&prefix, "attachments/m1/2.txt"))
            .await
            .unwrap()
            .is_none()
    );

    // Two concurrent publishers of one prefix: exactly one wins.
    let racing = vpath(&prefix, "attachments/m2");
    let mut tasks = Vec::new();
    for writer in 0..4 {
        let fs = Arc::clone(&fs);
        let racing = racing.clone();
        let leaf = vpath(&prefix, &format!("attachments/m2/{writer}.txt"));
        tasks.push(tokio::spawn(async move {
            fs.create_subtree_atomic(
                &racing,
                vec![AtomicSubtreeEntry {
                    path: leaf,
                    entry: Entry::bytes(vec![writer as u8]),
                }],
            )
            .await
            .is_ok()
        }));
    }
    let mut winners = 0;
    for task in tasks {
        if task.await.unwrap() {
            winners += 1;
        }
    }
    assert_eq!(winners, 1);
    assert_eq!(fs.list_dir(&racing).await.unwrap().len(), 1);
    fs.delete(&VirtualPath::new(prefix).unwrap()).await.unwrap();
}

#[tokio::test]
async fn oracle_query_translates_predicates_and_pages() {
    let Some((fs, prefix)) = oracle_root().await else {
        return;
    };
    let base = VirtualPath::new(prefix.clone()).unwrap();
    fs.ensure_index(
        &base,
        &IndexSpec::new(
            IndexName::new("by_scope").unwrap(),
            vec![key("scope")],
            IndexKind::Exact,
        ),
    )
    .await
    .unwrap();
    // Idempotent re-declaration; conflicting re-declaration fails.
    fs.ensure_index(
        &base,
        &IndexSpec::new(
            IndexName::new("by_scope").unwrap(),
            vec![key("scope")],
            IndexKind::Exact,
        ),
    )
    .await
    .unwrap();
    assert!(matches!(
        fs.ensure_index(
            &base,
            &IndexSpec::new(
                IndexName::new("by_scope").unwrap(),
                vec![key("other")],
                IndexKind::Exact,
            ),
        )
        .await,
        Err(FilesystemError::IndexConflict { .. })
    ));

    for (leaf, scope, n, flag, empty) in [
        ("r1", "tenant:acme/a", 2, true, ""),
        ("r2", "tenant:acme/b", 10, false, "x"),
        ("r3", "tenant:zeta/a", 99, true, "y"),
        ("r4", "tenant:acme%", 50, false, "z"),
    ] {
        fs.put(
            &vpath(&prefix, leaf),
            record(&[
                ("scope", IndexValue::Text(scope.into())),
                ("n", IndexValue::I64(n)),
                ("flag", IndexValue::Bool(flag)),
                ("maybe", IndexValue::Text(empty.into())),
            ]),
            CasExpectation::Absent,
        )
        .await
        .unwrap();
    }
    let paths = |entries: Vec<ironclaw_filesystem::VersionedEntry>| {
        entries
            .into_iter()
            .map(|e| e.path.as_str().rsplit('/').next().unwrap().to_string())
            .collect::<Vec<_>>()
    };
    let eq = fs
        .query(
            &base,
            &Filter::Eq {
                key: key("scope"),
                value: IndexValue::Text("tenant:acme/b".into()),
            },
            Page::first(10),
        )
        .await
        .unwrap();
    assert_eq!(paths(eq), vec!["r2"]);
    let empty_eq = fs
        .query(
            &base,
            &Filter::Eq {
                key: key("maybe"),
                value: IndexValue::Text(String::new()),
            },
            Page::first(10),
        )
        .await
        .unwrap();
    assert_eq!(paths(empty_eq), vec!["r1"], "empty-string equality");
    let prefix_on = fs
        .query(
            &base,
            &Filter::PrefixOn {
                key: key("scope"),
                value: IndexValue::Text("tenant:acme".into()),
            },
            Page::first(10),
        )
        .await
        .unwrap();
    assert_eq!(paths(prefix_on), vec!["r1", "r2", "r4"]);
    let literal_wildcard = fs
        .query(
            &base,
            &Filter::PrefixOn {
                key: key("scope"),
                value: IndexValue::Text("tenant:acme%".into()),
            },
            Page::first(10),
        )
        .await
        .unwrap();
    assert_eq!(
        paths(literal_wildcard),
        vec!["r4"],
        "LIKE metacharacters stay literal"
    );
    let range = fs
        .query(
            &base,
            &Filter::Range {
                key: key("n"),
                lo: IndexValue::I64(3),
                hi: IndexValue::I64(60),
            },
            Page::first(10),
        )
        .await
        .unwrap();
    assert_eq!(paths(range), vec!["r2", "r4"], "numeric, not lexicographic");
    let compound = fs
        .query(
            &base,
            &Filter::And(vec![
                Filter::Eq {
                    key: key("flag"),
                    value: IndexValue::Bool(true),
                },
                Filter::Or(vec![
                    Filter::Eq {
                        key: key("n"),
                        value: IndexValue::I64(99),
                    },
                    Filter::Eq {
                        key: key("n"),
                        value: IndexValue::I64(2),
                    },
                ]),
            ]),
            Page::first(10),
        )
        .await
        .unwrap();
    assert_eq!(paths(compound), vec!["r1", "r3"]);
    let paged = fs
        .query(&base, &Filter::All, Page::new(1, 2))
        .await
        .unwrap();
    assert_eq!(paths(paged), vec!["r2", "r3"]);
    let none = fs
        .query(&base, &Filter::Or(Vec::new()), Page::first(10))
        .await
        .unwrap();
    assert!(none.is_empty());
    fs.delete(&base).await.unwrap();
}

#[tokio::test]
async fn oracle_full_text_matches_whole_tokens_and_ranks_by_coverage() {
    let Some((fs, prefix)) = oracle_root().await else {
        return;
    };
    let base = VirtualPath::new(prefix.clone()).unwrap();
    fs.ensure_index(
        &base,
        &IndexSpec::new(
            IndexName::new("body_fts").unwrap(),
            vec![key("body")],
            IndexKind::Fts,
        ),
    )
    .await
    .unwrap();
    for (leaf, body) in [
        ("a", "Oracle AI Database stores agent memory"),
        ("b", "agent memory with vector search"),
        ("c", "trusty rusty oracles"),
        ("d", "Memory: the AGENT remembers; database-backed!"),
    ] {
        fs.put(
            &vpath(&prefix, leaf),
            record(&[("body", IndexValue::Text(body.into()))]),
            CasExpectation::Absent,
        )
        .await
        .unwrap();
    }
    let names = |entries: Vec<ironclaw_filesystem::VersionedEntry>| {
        entries
            .into_iter()
            .map(|e| e.path.as_str().rsplit('/').next().unwrap().to_string())
            .collect::<Vec<_>>()
    };
    let all_terms = fs
        .query(
            &base,
            &Filter::Fts {
                key: key("body"),
                query: "agent memory".into(),
            },
            Page::first(10),
        )
        .await
        .unwrap();
    assert_eq!(names(all_terms), vec!["a", "b", "d"]);
    let whole_token = fs
        .query(
            &base,
            &Filter::Fts {
                key: key("body"),
                query: "oracle".into(),
            },
            Page::first(10),
        )
        .await
        .unwrap();
    assert_eq!(names(whole_token), vec!["a"], "`oracles` is not `oracle`");
    let stop_words_only = fs
        .query(
            &base,
            &Filter::Fts {
                key: key("body"),
                query: "the and of".into(),
            },
            Page::first(10),
        )
        .await
        .unwrap();
    assert!(stop_words_only.is_empty());
    let ranked = fs
        .query(
            &base,
            &Filter::FtsRanked {
                key: key("body"),
                query: "agent database memory".into(),
                limit: 3,
            },
            Page::first(10),
        )
        .await
        .unwrap();
    assert_eq!(names(ranked), vec!["a", "d", "b"]);
    fs.delete(&base).await.unwrap();
}

#[tokio::test]
async fn oracle_vector_nearest_ranks_by_cosine_similarity() {
    let Some((fs, prefix)) = oracle_root().await else {
        return;
    };
    let base = VirtualPath::new(prefix.clone()).unwrap();
    fs.ensure_index(
        &base,
        &IndexSpec::new(
            IndexName::new("embedding").unwrap(),
            vec![key("embedding")],
            IndexKind::Vector { dim: 3 },
        ),
    )
    .await
    .unwrap();
    for (leaf, vector) in [
        ("east", [1.0_f32, 0.0, 0.0]),
        ("north", [0.0, 1.0, 0.0]),
        ("northeast", [0.7, 0.7, 0.0]),
        ("zero", [0.0, 0.0, 0.0]),
    ] {
        fs.put(
            &vpath(&prefix, leaf),
            record(&[("embedding", IndexValue::Bytes(embedding_bytes(&vector)))]),
            CasExpectation::Absent,
        )
        .await
        .unwrap();
    }
    // A wrong-dimension vector never ranks.
    fs.put(
        &vpath(&prefix, "wide"),
        record(&[(
            "embedding",
            IndexValue::Bytes(embedding_bytes(&[1.0, 0.0, 0.0, 0.0])),
        )]),
        CasExpectation::Absent,
    )
    .await
    .unwrap();
    let nearest = fs
        .query(
            &base,
            &Filter::VectorNearest {
                key: key("embedding"),
                embedding: vec![0.9, 0.1, 0.0],
                limit: 3,
            },
            Page::first(10),
        )
        .await
        .unwrap();
    let names: Vec<_> = nearest
        .iter()
        .map(|e| e.path.as_str().rsplit('/').next().unwrap())
        .collect();
    assert_eq!(names, vec!["east", "northeast", "north"]);
    assert!(
        matches!(
            nearest[0].entry.indexed.get(&key("embedding")),
            Some(IndexValue::Bytes(_))
        ),
        "materialized entries carry their projection"
    );
    // Rewriting an entry replaces its vector row.
    fs.put(
        &vpath(&prefix, "north"),
        record(&[(
            "embedding",
            IndexValue::Bytes(embedding_bytes(&[1.0, 0.05, 0.0])),
        )]),
        CasExpectation::Any,
    )
    .await
    .unwrap();
    let nearest = fs
        .query(
            &base,
            &Filter::VectorNearest {
                key: key("embedding"),
                embedding: vec![1.0, 0.0, 0.0],
                limit: 2,
            },
            Page::first(10),
        )
        .await
        .unwrap();
    let names: Vec<_> = nearest
        .iter()
        .map(|e| e.path.as_str().rsplit('/').next().unwrap())
        .collect();
    assert_eq!(names, vec!["east", "north"]);
    fs.delete(&base).await.unwrap();
}

#[tokio::test]
async fn oracle_ordered_query_pages_with_a_keyset_cursor() {
    let Some((fs, prefix)) = oracle_root().await else {
        return;
    };
    let base = VirtualPath::new(prefix.clone()).unwrap();
    let index = IndexName::new("by_thread_time").unwrap();
    fs.ensure_index(
        &base,
        &IndexSpec::new(
            index.clone(),
            vec![key("thread"), key("at"), key("id")],
            IndexKind::Exact,
        ),
    )
    .await
    .unwrap();
    for (leaf, thread, at, id) in [
        ("m1", "t1", -5, "a"),
        ("m2", "t1", 10, "b"),
        ("m3", "t1", 10, "c"),
        ("m4", "t1", 200, "d"),
        ("m5", "t2", 1, "e"),
    ] {
        fs.put(
            &vpath(&prefix, &format!("msgs/{leaf}")),
            record(&[
                ("thread", IndexValue::Text(thread.into())),
                ("at", IndexValue::I64(at)),
                ("id", IndexValue::Text(id.into())),
            ]),
            CasExpectation::Absent,
        )
        .await
        .unwrap();
    }
    let thread_filter = Filter::Eq {
        key: key("thread"),
        value: IndexValue::Text("t1".into()),
    };
    let page = OrderedPage::new(
        index.clone(),
        key("at"),
        key("id"),
        SortDirection::Ascending,
        2,
    );
    let ids = |entries: &[ironclaw_filesystem::VersionedEntry]| {
        entries
            .iter()
            .map(|e| match e.entry.indexed.get(&key("id")) {
                Some(IndexValue::Text(id)) => id.clone(),
                other => panic!("missing id: {other:?}"),
            })
            .collect::<Vec<_>>()
    };
    let first = fs
        .query_ordered(&vpath(&prefix, "msgs"), &thread_filter, &page)
        .await
        .unwrap();
    assert_eq!(ids(&first), vec!["a", "b"]);
    let second = fs
        .query_ordered(
            &vpath(&prefix, "msgs"),
            &thread_filter,
            &page.clone().after(OrderedQueryCursor {
                value: IndexValue::I64(10),
                tie_breaker: IndexValue::Text("b".into()),
            }),
        )
        .await
        .unwrap();
    assert_eq!(ids(&second), vec!["c", "d"]);
    let descending = OrderedPage::new(
        index.clone(),
        key("at"),
        key("id"),
        SortDirection::Descending,
        10,
    );
    let all_desc = fs
        .query_ordered(&base, &thread_filter, &descending)
        .await
        .unwrap();
    assert_eq!(ids(&all_desc), vec!["d", "c", "b", "a"]);

    // Updates and deletes keep the projection in step.
    fs.put(
        &vpath(&prefix, "msgs/m4"),
        record(&[
            ("thread", IndexValue::Text("t2".into())),
            ("at", IndexValue::I64(200)),
            ("id", IndexValue::Text("d".into())),
        ]),
        CasExpectation::Any,
    )
    .await
    .unwrap();
    fs.delete(&vpath(&prefix, "msgs/m1")).await.unwrap();
    let after_changes = fs
        .query_ordered(&base, &thread_filter, &descending)
        .await
        .unwrap();
    assert_eq!(ids(&after_changes), vec!["c", "b"]);
    fs.delete(&base).await.unwrap();
}

#[tokio::test]
async fn oracle_events_and_sequences_are_monotonic_and_scoped() {
    let Some((fs, prefix)) = oracle_root().await else {
        return;
    };
    let log = vpath(&prefix, "events/log");
    let other = vpath(&prefix, "events/other");
    let first = fs.append(&log, b"one".to_vec()).await.unwrap();
    let batch = fs
        .append_batch(&log, vec![b"two".to_vec(), Vec::new(), b"four".to_vec()])
        .await
        .unwrap();
    fs.append(&other, b"elsewhere".to_vec()).await.unwrap();
    assert_eq!(batch.len(), 3);
    assert!(first < batch[0] && batch[0] < batch[1] && batch[1] < batch[2]);
    let records = fs.tail(&log, SeqNo::ZERO).await.unwrap();
    let payloads: Vec<_> = records.iter().map(|r| r.payload.clone()).collect();
    assert_eq!(
        payloads,
        vec![
            b"one".to_vec(),
            b"two".to_vec(),
            Vec::new(),
            b"four".to_vec()
        ]
    );
    let bounded = fs.tail_bounded(&log, first, 2).await.unwrap();
    assert_eq!(bounded.len(), 2);
    assert_eq!(
        fs.head_seq(&log, SeqNo::ZERO).await.unwrap(),
        Some(batch[2])
    );
    assert_eq!(fs.head_seq(&log, batch[2]).await.unwrap(), None);

    let counter = vpath(&prefix, "seq/a");
    assert_eq!(
        fs.reserve_sequence(&counter).await.unwrap(),
        SeqNo::from_backend(1)
    );
    assert_eq!(
        fs.reserve_sequence(&counter).await.unwrap(),
        SeqNo::from_backend(2)
    );
    let mut txn = fs
        .begin(&VirtualPath::new(prefix.clone()).unwrap())
        .await
        .unwrap();
    assert_eq!(
        txn.reserve_sequence_range(&counter, 5).await.unwrap(),
        SeqNo::from_backend(7)
    );
    txn.commit().await.unwrap();
    assert_eq!(
        fs.reserve_sequence(&counter).await.unwrap(),
        SeqNo::from_backend(8)
    );

    // Like PostgreSQL, a subtree holding only events and counters is not an
    // entry; once it holds one, deleting it sweeps the log and the counters so
    // a recreated path starts fresh.
    let root = VirtualPath::new(prefix.clone()).unwrap();
    assert!(matches!(
        fs.delete(&root).await,
        Err(FilesystemError::NotFound { .. })
    ));
    fs.write_file(&vpath(&prefix, "events/marker"), b"m")
        .await
        .unwrap();
    fs.delete(&root).await.unwrap();
    assert!(fs.tail(&log, SeqNo::ZERO).await.unwrap().is_empty());
    assert_eq!(
        fs.reserve_sequence(&counter).await.unwrap(),
        SeqNo::from_backend(1)
    );
    fs.write_file(&vpath(&prefix, "marker"), b"m")
        .await
        .unwrap();
    fs.delete(&root).await.unwrap();
}

#[tokio::test]
async fn oracle_multi_key_transactions_commit_and_roll_back() {
    let Some((fs, prefix)) = oracle_root().await else {
        return;
    };
    let base = VirtualPath::new(prefix.clone()).unwrap();
    let a = vpath(&prefix, "a");
    let b = vpath(&prefix, "b");
    let mut txn = fs.begin(&base).await.unwrap();
    txn.put(&a, Entry::bytes(b"a".to_vec()), CasExpectation::Absent)
        .await
        .unwrap();
    txn.put(&b, Entry::bytes(b"b".to_vec()), CasExpectation::Absent)
        .await
        .unwrap();
    assert_eq!(txn.get(&a).await.unwrap().unwrap().entry.body, b"a");
    txn.rollback().await;
    assert!(fs.get(&a).await.unwrap().is_none());

    let mut txn = fs.begin(&base).await.unwrap();
    txn.put(&a, Entry::bytes(b"a".to_vec()), CasExpectation::Absent)
        .await
        .unwrap();
    txn.put(&b, Entry::bytes(b"b".to_vec()), CasExpectation::Absent)
        .await
        .unwrap();
    assert!(matches!(
        txn.put(
            &VirtualPath::new("/tenants/elsewhere/x").unwrap(),
            Entry::bytes(Vec::new()),
            CasExpectation::Any
        )
        .await,
        Err(FilesystemError::PathOutsideMount { .. })
    ));
    txn.commit().await.unwrap();
    assert_eq!(fs.read_file(&b).await.unwrap(), b"b");
    fs.delete(&base).await.unwrap();
}

#[tokio::test]
async fn oracle_list_dir_page_uses_a_stable_name_keyset() {
    let Some((fs, prefix)) = oracle_root().await else {
        return;
    };
    for leaf in ["a.json", "b.json", "c.json", "nested/value.json"] {
        fs.put(
            &vpath(&prefix, leaf),
            Entry::bytes(Vec::new()),
            CasExpectation::Absent,
        )
        .await
        .unwrap();
    }
    let root = VirtualPath::new(prefix.clone()).unwrap();
    let first = fs.list_dir_page(&root, None, 2).await.unwrap();
    let second = fs
        .list_dir_page(&root, first.last().map(|e| e.name.as_str()), 2)
        .await
        .unwrap();
    let names: BTreeMap<_, _> = first
        .iter()
        .chain(second.iter())
        .map(|e| (e.name.clone(), e.file_type))
        .collect();
    assert_eq!(first.len(), 2);
    assert_eq!(
        names.into_iter().collect::<Vec<_>>(),
        vec![
            ("a.json".to_string(), FileType::File),
            ("b.json".to_string(), FileType::File),
            ("c.json".to_string(), FileType::File),
            ("nested".to_string(), FileType::Directory),
        ]
    );
    assert!(matches!(
        fs.list_dir_page(&vpath(&prefix, "missing"), None, 2).await,
        Err(FilesystemError::NotFound { .. })
    ));
    fs.create_dir_all(&vpath(&prefix, "made/by/mkdir"))
        .await
        .unwrap();
    assert_eq!(
        fs.stat(&vpath(&prefix, "made/by")).await.unwrap().file_type,
        FileType::Directory
    );
    fs.delete(&root).await.unwrap();
}
