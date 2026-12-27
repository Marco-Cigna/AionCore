# Marco-Cigna/AionCore fork

A personal fork of [iOfficeAI/AionCore](https://github.com/iOfficeAI/AionCore), the backend
(`aioncore.exe`) that the [AionUi fork](https://github.com/Marco-Cigna/AionUi) runs. It exists for
the team token-efficiency work described in the AionUi fork at
`docs/prds/teams/team-token-efficiency-plan.md`.

## Branches

| Branch | Purpose |
|---|---|
| `main` | Exact mirror of `upstream/main`. Never commit here. |
| `feat/team-efficiency` | The fork's work. Upstream is merged in, never rebased. |

Remotes: `origin` is this fork, `upstream` is iOfficeAI/AionCore.

## Following upstream

From `feat/team-efficiency` with a clean working tree:

```powershell
node scripts/fork/sync-upstream.mjs --dry-run          # what would come in, conflicts expected
node scripts/fork/sync-upstream.mjs --verify --push    # merge upstream/main, check, push
node scripts/fork/sync-upstream.mjs --release          # merge the newest vX.Y.Z tag instead
```

The script fast-forwards `main` to `upstream/main`, merges into the current branch as one
`chore(fork): sync with …` commit, and turns on git rerere so a resolved conflict is replayed
next time. With `--push`, it pushes both `main` and the fork branch to `origin`.

To keep merges painless, fork-only files live in their own paths (`FORK.md`, `scripts/fork/`).
Changes to upstream code stay behind team settings, so they can also be offered upstream as PRs.

## Database migrations

Fork-only migrations use their own range starting at `900001_` (in `crates/aionui-db/migrations/`),
never upstream's next sequential number. Upstream keeps adding `045_`, `046_`, … and sqlx applies
any unapplied migration regardless of order, so both sets coexist after a merge without renaming.
`crates/aionui-db/tests/fork_migration_range.rs` checks this. The next free number after
`900006_team_attempt_tokens.sql` is `900007`.

sqlx checksums each migration's raw bytes, so line endings are part of a shipped migration.
Fork migrations are pinned to LF in `.gitattributes`. Upstream migrations are left to Git's
platform default, because existing Windows profiles recorded them as CRLF. A build with the
wrong endings stops at startup with "migration 900001 was previously applied but has been
modified". Smoke-test a new build on a copy of a real profile's database: an empty profile
has no recorded checksums, so it cannot show this.

Migration 900006 adds a nullable attempt total to `team_turn_usage`. Missing totals remain
unknown. Historical context snapshots cannot establish work across an entire turn.

Before the first launch, stop all writers and take a consistent backup of
`%APPDATA%\AionUi\aionui\aionui-backend.db` including committed WAL data. Keep the matching
binaries. Older builds refuse this schema. If a rollback becomes necessary, preserve the
upgraded profile and reconcile newer writes into a separate copy of the backup. Never
override the migration check. The paired schema test in
`crates/aionui-db/tests/database_newer_than_app.rs` exercises known fixture inserts only.

## Optional team and preview settings

Set these environment variables on the Core process before launch. Both default to off.

- `AIONUI_TEAM_ACTIVITY_DELTAS=1` enables shorter worker updates for Codex leads when
  wake diffs are enabled. An update can reuse a confirmed baseline in the same context.
  New, uncertain or reset contexts receive the full worker snapshot.
- `AIONUI_ANTIGRAVITY_PREVIEW=1` enables a temporary plain-text preview in a supporting
  AionUi client. Drafts are bounded to 4 KiB and cleared on tool and terminal transitions.
  Only the canonical reply enters history. Each turn still starts its own process.

To compare a change, hold the task, provider, model and reasoning settings fixed and check
completed work, fresh tokens, retries, elapsed time and CPU. Debug tracing includes local
turn timings, compaction observations and available attempt usage. The local timings do
not separate provider queueing, prefill and decoding.

## GitHub Actions

Actions are turned off on this fork. Otherwise upstream's `release-please` and release workflows
would run on every push to `main`, opening release PRs and building releases here. Turn them back on
under Settings → Actions if the fork needs its own CI.

## Building

Needs Rust (rustup reads `rust-toolchain.toml`) and the MSVC C++ Build Tools.

```powershell
cargo build --release -p aionui-app    # -> target\release\aioncore.exe
```

## Required at runtime

Every PC that runs this build needs claude-swap (`cswap`). `aioncore` runs `cswap status --json` to
see which Claude account is active, so Claude teammates paused by a usage limit can resume after you
switch accounts. Setting up the AionUi fork installs it; to install it yourself:

```powershell
uv tool install claude-swap
cswap add    # save the account Claude Code is signed in to
```
