//! Downgrade detection: opening a database written by a NEWER app version.
//!
//! When `_sqlx_migrations` contains a version this binary's embedded migrator
//! does not know, sqlx fails with `MigrateError::VersionMissing`. Startup must
//! surface the dedicated `database.newer_than_app` stage (Sentry ELECTRON-31Z)
//! instead of the generic `database.migration` one, and must NOT treat the
//! intact-but-newer database as corruption to back up and rebuild.

use aionui_db::{
    DATABASE_NEWER_THAN_APP_STAGE, DatabaseInitOptions, DbError, init_database_staged,
    init_database_staged_with_options, latest_known_migration_version,
};

/// A migration version far above anything this binary will ever ship.
const FUTURE_MIGRATION_VERSION: i64 = 999_999;

async fn seed_future_migration_row(path: &std::path::Path) {
    let db = init_database_staged(path).await.unwrap();
    sqlx::query(
        "INSERT INTO _sqlx_migrations (version, description, installed_on, success, checksum, execution_time)
         VALUES (?, 'from a newer app version', CURRENT_TIMESTAMP, TRUE, x'00', 0)",
    )
    .bind(FUTURE_MIGRATION_VERSION)
    .execute(db.pool())
    .await
    .unwrap();
    db.close().await;
}

#[tokio::test]
async fn newer_database_fails_with_dedicated_stage() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("aionui-backend.db");
    seed_future_migration_row(&path).await;

    let err = init_database_staged(&path).await.expect_err("downgrade must fail");
    assert_eq!(err.stage(), DATABASE_NEWER_THAN_APP_STAGE);

    let source = err.into_source();
    assert_eq!(source.missing_migration_version(), Some(FUTURE_MIGRATION_VERSION));
    assert!(
        matches!(
            &source,
            DbError::Migration(sqlx::migrate::MigrateError::VersionMissing(v)) if *v == FUTURE_MIGRATION_VERSION
        ),
        "unexpected source error: {source}"
    );
}

#[tokio::test]
async fn newer_database_is_not_recovered_as_corruption() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("aionui-backend.db");
    seed_future_migration_row(&path).await;

    // Even with the rebuild flag authorized, an intact newer database must not
    // be backed up and replaced — that would destroy the user's data when the
    // actual fix is upgrading the app.
    let err = init_database_staged_with_options(
        &path,
        DatabaseInitOptions {
            recover_corrupted_database: true,
        },
    )
    .await
    .expect_err("downgrade must fail even with recovery authorized");
    assert_eq!(err.stage(), DATABASE_NEWER_THAN_APP_STAGE);
    assert!(path.exists(), "database file must be left in place");

    let backups: Vec<_> = std::fs::read_dir(dir.path())
        .unwrap()
        .filter_map(Result::ok)
        .filter(|e| e.file_name().to_string_lossy().contains(".backup."))
        .collect();
    assert!(backups.is_empty(), "no backup/rebuild for a newer database");
}

#[tokio::test]
async fn genuine_migration_failures_keep_generic_stage() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("aionui-backend.db");

    // Tamper with an applied migration's checksum: sqlx reports
    // VersionMismatch, which is not a downgrade and must keep the generic
    // migration stage.
    let db = init_database_staged(&path).await.unwrap();
    sqlx::query(
        "UPDATE _sqlx_migrations SET checksum = x'00' WHERE version = (SELECT MAX(version) FROM _sqlx_migrations)",
    )
    .execute(db.pool())
    .await
    .unwrap();
    db.close().await;

    let err = init_database_staged(&path)
        .await
        .expect_err("checksum mismatch must fail");
    assert_eq!(err.stage(), "database.migration");
    assert_eq!(err.into_source().missing_migration_version(), None);
}

#[test]
fn latest_known_migration_version_is_present_and_sane() {
    let version = latest_known_migration_version().expect("embedded migrations must not be empty");
    // 037 is the newest migration at the time this test was written; the
    // constant only moves forward.
    assert!(version >= 37, "unexpectedly low migration version: {version}");
    assert!(version < FUTURE_MIGRATION_VERSION);
}

/// Exercise both sides of 900006 using two real migration sets. All copies
/// live in a temporary directory. Never edit the migration ledger or relax
/// the older migrator's version check.
#[tokio::test]
async fn attempt_receipts_upgrade_and_reconcile_writes_into_an_isolated_legacy_copy() {
    use sqlx::{Connection, SqliteConnection, migrate::Migrator, sqlite::SqliteConnectOptions};
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("upgraded.db");
    let snapshot = dir.path().join("snapshot.db");
    let rollback = dir.path().join("legacy.db");
    let migrations = sqlx::migrate!();
    let through = |version| Migrator {
        migrations: migrations
            .iter()
            .filter(|m| m.version <= version)
            .cloned()
            .collect::<Vec<_>>()
            .into(),
        ..Migrator::DEFAULT
    };
    let old = through(900005);
    let new = through(900006);
    let options = SqliteConnectOptions::new()
        .filename(&path)
        .create_if_missing(true)
        .foreign_keys(false);
    let mut db = SqliteConnection::connect_with(&options).await.unwrap();
    sqlx::query("PRAGMA legacy_alter_table=ON")
        .execute(&mut db)
        .await
        .unwrap();
    old.run(&mut db).await.unwrap();
    sqlx::query("PRAGMA foreign_keys=ON").execute(&mut db).await.unwrap();
    // Normal startup seeds the system user outside the SQL migrations.
    sqlx::query("INSERT INTO users(id,username,password_hash,created_at,updated_at) VALUES ('test-owner','fixture','unused',1,1)")
        .execute(&mut db).await.unwrap();
    sqlx::query(
        "INSERT INTO conversations(id,user_id,name,type,extra,pinned,created_at,updated_at)
        VALUES ('chat','test-owner','test','codex','{}',0,1,1)",
    )
    .execute(&mut db)
    .await
    .unwrap();
    const USAGE: &str = "INSERT INTO team_turn_usage(id,team_id,slot_id,conversation_id,turn_id,work_source,backend,status,started_at,finished_at)
        VALUES (?, 'team','slot','chat',?,'test','codex','completed',1,2)";
    sqlx::query(USAGE)
        .bind("one")
        .bind("first")
        .execute(&mut db)
        .await
        .unwrap();
    sqlx::query("VACUUM INTO ?")
        .bind(snapshot.to_str().unwrap())
        .execute(&mut db)
        .await
        .unwrap();
    new.run(&mut db).await.unwrap();
    assert_eq!(
        sqlx::query_scalar::<_, Option<i64>>("SELECT attempt_tokens FROM team_turn_usage")
            .fetch_one(&mut db)
            .await
            .unwrap(),
        None
    );
    sqlx::query(USAGE)
        .bind("two")
        .bind("second")
        .execute(&mut db)
        .await
        .unwrap();
    sqlx::query("UPDATE team_turn_usage SET attempt_tokens=42 WHERE id='two'")
        .execute(&mut db)
        .await
        .unwrap();
    sqlx::query(
        "INSERT INTO messages(id,conversation_id,type,content,hidden,created_at)
        VALUES ('reply','chat','text','{}',0,3)",
    )
    .execute(&mut db)
    .await
    .unwrap();
    assert!(matches!(
        old.run(&mut db).await,
        Err(sqlx::migrate::MigrateError::VersionMissing(900006))
    ));
    db.close().await.unwrap();

    std::fs::copy(&snapshot, &rollback).unwrap();
    let mut legacy = SqliteConnection::connect_with(&SqliteConnectOptions::new().filename(rollback))
        .await
        .unwrap();
    old.run(&mut legacy).await.unwrap();
    sqlx::query("ATTACH DATABASE ? AS upgraded")
        .bind(path.to_str().unwrap())
        .execute(&mut legacy)
        .await
        .unwrap();
    // Only the added column is incompatible. Keep the original upgraded copy
    // for its receipts, and replay the known fixture inserts transactionally.
    let mut transaction = legacy.begin().await.unwrap();
    sqlx::query("INSERT INTO main.messages SELECT * FROM upgraded.messages WHERE id='reply'")
        .execute(&mut *transaction)
        .await
        .unwrap();
    sqlx::query(
        "INSERT INTO main.team_turn_usage SELECT id, team_id, slot_id, conversation_id, turn_id, task_id, work_source,
        backend, model, status, input_tokens, output_tokens, cache_read_tokens, cache_write_tokens, thought_tokens,
        context_size, context_window, cost_usd, started_at, finished_at FROM upgraded.team_turn_usage WHERE id='two'",
    )
    .execute(&mut *transaction)
    .await
    .unwrap();
    transaction.commit().await.unwrap();
    for (sql, expected) in [
        ("SELECT COUNT(*) FROM main.team_turn_usage", 2),
        (
            "SELECT COUNT(*) FROM main.messages WHERE id='reply' AND conversation_id='chat'",
            1,
        ),
        ("SELECT attempt_tokens FROM upgraded.team_turn_usage WHERE id='two'", 42),
        ("SELECT COUNT(*) FROM pragma_foreign_key_check", 0),
    ] {
        assert_eq!(
            sqlx::query_scalar::<_, i64>(sql).fetch_one(&mut legacy).await.unwrap(),
            expected
        );
    }
    assert_eq!(
        sqlx::query_scalar::<_, String>("PRAGMA main.integrity_check")
            .fetch_one(&mut legacy)
            .await
            .unwrap(),
        "ok"
    );
    old.run(&mut legacy).await.unwrap();
    legacy.close().await.unwrap();
}
