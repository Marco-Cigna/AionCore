//! Guards the fork's migration numbering (see `FORK.md`).
//!
//! Fork-only migrations live at `900001+` so they never collide with upstream's
//! sequential numbers. sqlx applies every unapplied migration regardless of
//! order, so:
//! - a database migrated by upstream only (e.g. at 044) picks up the fork's
//!   migrations, and
//! - a database that already has the fork's migrations still accepts upstream's
//!   next migration (`045`, …) when it is merged in later.

use std::borrow::Cow;
use std::path::Path;

use sqlx::SqlitePool;
use sqlx::migrate::{Migration, MigrationType, Migrator};
use sqlx::sqlite::SqlitePoolOptions;

const FORK_MIGRATION_FLOOR: i64 = 900_000;

async fn bundled() -> Migrator {
    Migrator::new(Path::new("migrations")).await.unwrap()
}

fn migrator_with(migrations: Vec<Migration>) -> Migrator {
    Migrator {
        migrations: Cow::Owned(migrations),
        ignore_missing: false,
        locking: true,
        no_tx: false,
    }
}

async fn file_pool(path: &Path) -> SqlitePool {
    let url = format!("sqlite://{}?mode=rwc", path.display());
    let pool = SqlitePoolOptions::new().max_connections(1).connect(&url).await.unwrap();
    // Upstream table-rebuild migrations (e.g. 030) run with FKs off, as the
    // app's own migration path does.
    sqlx::query("PRAGMA foreign_keys = OFF").execute(&pool).await.unwrap();
    pool
}

async fn applied_versions(pool: &SqlitePool) -> Vec<i64> {
    sqlx::query_scalar("SELECT version FROM _sqlx_migrations ORDER BY version")
        .fetch_all(pool)
        .await
        .unwrap()
}

#[tokio::test]
async fn fork_migrations_sit_above_every_upstream_version() {
    let full = bundled().await;
    let fork: Vec<i64> = full
        .migrations
        .iter()
        .map(|m| m.version)
        .filter(|v| *v >= FORK_MIGRATION_FLOOR)
        .collect();
    assert!(
        !fork.is_empty(),
        "fork migrations must use the {FORK_MIGRATION_FLOOR}+ range"
    );
    let highest_upstream = full
        .migrations
        .iter()
        .map(|m| m.version)
        .filter(|v| *v < FORK_MIGRATION_FLOOR)
        .max()
        .unwrap();
    assert!(
        highest_upstream < 1_000,
        "an upstream-range migration looks misnumbered: {highest_upstream}"
    );
}

/// sqlx checksums the raw file bytes, and shipped fork builds recorded the LF
/// form. A CRLF checkout compiles a binary that refuses every existing profile
/// with "migration 900001 was previously applied but has been modified".
#[test]
fn fork_migrations_are_checked_out_with_lf_line_endings() {
    let mut checked = 0;
    let mut crlf = Vec::new();
    for entry in std::fs::read_dir("migrations").unwrap() {
        let path = entry.unwrap().path();
        let name = path.file_name().unwrap().to_string_lossy().into_owned();
        let version = name.split('_').next().and_then(|v| v.parse::<i64>().ok());
        if version.is_none_or(|v| v < FORK_MIGRATION_FLOOR) {
            continue;
        }
        checked += 1;
        if std::fs::read(&path).unwrap().contains(&b'\r') {
            crlf.push(name);
        }
    }
    crlf.sort();
    assert!(checked > 0, "no fork migrations found");
    assert!(
        crlf.is_empty(),
        "fork migrations must use LF (see .gitattributes); delete and check out again: {crlf:?}"
    );
}

#[tokio::test]
async fn upstream_only_database_picks_up_fork_migrations() {
    let dir = tempfile::tempdir().unwrap();
    let pool = file_pool(&dir.path().join("db.sqlite")).await;
    let full = bundled().await;

    let upstream_only = full
        .migrations
        .iter()
        .filter(|m| m.version < FORK_MIGRATION_FLOOR)
        .cloned()
        .collect();
    migrator_with(upstream_only).run(&pool).await.unwrap();
    assert!(applied_versions(&pool).await.iter().all(|v| *v < FORK_MIGRATION_FLOOR));

    full.run(&pool).await.unwrap();
    let applied = applied_versions(&pool).await;
    assert!(applied.contains(&900_001));
    assert!(applied.contains(&900_002));
}

#[tokio::test]
async fn later_upstream_migration_still_applies_after_fork_migrations() {
    let dir = tempfile::tempdir().unwrap();
    let pool = file_pool(&dir.path().join("db.sqlite")).await;
    let full = bundled().await;
    full.run(&pool).await.unwrap();

    // Stand-in for upstream's next migration, numbered right after its current
    // highest one but below the fork range.
    let next_upstream = full
        .migrations
        .iter()
        .map(|m| m.version)
        .filter(|v| *v < FORK_MIGRATION_FLOOR)
        .max()
        .unwrap()
        + 1;
    let mut with_upstream_next = full.migrations.to_vec();
    with_upstream_next.push(Migration::new(
        next_upstream,
        Cow::Borrowed("future upstream probe"),
        MigrationType::Simple,
        Cow::Borrowed("CREATE TABLE future_upstream_probe (id INTEGER PRIMARY KEY);"),
        false,
    ));
    with_upstream_next.sort_by_key(|m| m.version);
    migrator_with(with_upstream_next).run(&pool).await.unwrap();

    assert!(applied_versions(&pool).await.contains(&next_upstream));
    let probe: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM future_upstream_probe")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(probe, 0);
}
