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
`crates/aionui-db/tests/fork_migration_range.rs` checks this. Add the next fork migration as
`900003_…`.

A database opened by this build can't be opened by stock `aioncore` afterwards (it reports
"database newer than app"). Back up `%APPDATA%\AionUi\aionui\aionui-backend.db` before the first
run of a build that adds fork migrations.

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
