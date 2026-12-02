#!/usr/bin/env node
/**
 * @license
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * Bring upstream AionCore (iOfficeAI/AionCore) into this fork without losing the
 * fork's own commits. Same approach as the AionUi fork's scripts/sync-upstream.mjs.
 *
 * Strategy: merge, never rebase. The fork branch keeps its commits as they are
 * (nothing to force-push), and each sync is one merge commit. Git rerere is
 * switched on so a conflict resolved once is replayed on later syncs. Local
 * `main` is fast-forwarded to mirror upstream/main exactly.
 *
 * Usage (run on the fork branch, with a clean working tree):
 *   node scripts/fork/sync-upstream.mjs             merge upstream/main
 *   node scripts/fork/sync-upstream.mjs --release   merge the newest upstream release tag (vX.Y.Z)
 *   node scripts/fork/sync-upstream.mjs --ref <r>   merge any upstream ref or tag
 *   node scripts/fork/sync-upstream.mjs --dry-run   show what would come in, change nothing
 *   node scripts/fork/sync-upstream.mjs --verify    after merging: cargo check + team crate tests
 *   node scripts/fork/sync-upstream.mjs --push      also push the mirrored main and this branch to origin
 */

import { spawnSync } from 'node:child_process';

const UPSTREAM_URL = 'https://github.com/iOfficeAI/AionCore.git';
const args = process.argv.slice(2);
const has = (flag) => args.includes(flag);
const valueOf = (flag) => {
  const index = args.indexOf(flag);
  return index >= 0 ? args[index + 1] : undefined;
};

function git(gitArgs, { allowFail = false } = {}) {
  const result = spawnSync('git', gitArgs, { encoding: 'utf8' });
  if (result.status !== 0 && !allowFail) {
    console.error(`git ${gitArgs.join(' ')} failed:\n${result.stderr || result.stdout}`);
    process.exit(1);
  }
  return { ok: result.status === 0, out: (result.stdout || '').trim(), err: (result.stderr || '').trim() };
}

function run(command, commandArgs, undoHint) {
  console.log(`\n> ${command} ${commandArgs.join(' ')}`);
  const result = spawnSync(command, commandArgs, { stdio: 'inherit', shell: process.platform === 'win32' });
  if (result.status !== 0) {
    console.error(`\n${command} ${commandArgs.join(' ')} failed.`);
    if (undoHint) console.error(`The merge is committed; fix forward or undo with:\n  ${undoHint}`);
    process.exit(result.status ?? 1);
  }
}

/** Compile everything and run the team crate's tests (where the fork's changes live). */
function verify(undoHint) {
  run('cargo', ['check', '--workspace', '--all-targets'], undoHint);
  run('cargo', ['test', '-p', 'aionui-team', '-p', 'aionui-team-prompts'], undoHint);
  console.log('\nVerified: workspace compiles and team tests pass.');
}

function push(branch) {
  git(['push', 'origin', 'main:main']);
  git(['push', '-u', 'origin', branch]);
  console.log(`Pushed main (mirror) and ${branch} to origin.`);
}

// --- Preconditions -----------------------------------------------------------

const branch = git(['rev-parse', '--abbrev-ref', 'HEAD']).out;
if (branch === 'HEAD' || branch === 'main') {
  console.error(`Check out the fork branch first (current: ${branch}). main only mirrors upstream.`);
  process.exit(1);
}
if (git(['status', '--porcelain', '--untracked-files=no']).out) {
  console.error('Commit or stash your changes first: the working tree has uncommitted changes.');
  process.exit(1);
}

if (!git(['remote', 'get-url', 'upstream'], { allowFail: true }).ok) {
  git(['remote', 'add', 'upstream', UPSTREAM_URL]);
  console.log(`Added remote upstream -> ${UPSTREAM_URL}`);
}
git(['config', 'rerere.enabled', 'true']);
git(['config', 'rerere.autoupdate', 'true']);

console.log('Fetching upstream...');
git(['fetch', 'upstream', '--tags', '--prune']);

// --- Pick the target ---------------------------------------------------------

let target = valueOf('--ref') ?? 'upstream/main';
if (has('--release')) {
  const tags = git(['tag', '--list', 'v*', '--merged', 'upstream/main', '--sort=-v:refname']).out.split('\n');
  target = tags.find((tag) => /^v\d+\.\d+\.\d+$/.test(tag)) ?? '';
  if (!target) {
    console.error('No vX.Y.Z release tag found on upstream/main.');
    process.exit(1);
  }
}
if (!git(['rev-parse', '--verify', '--quiet', `${target}^{commit}`], { allowFail: true }).ok) {
  console.error(`Unknown ref: ${target}`);
  process.exit(1);
}

// Keep local main as a mirror of upstream/main (fast-forward only).
const mainExists = git(['rev-parse', '--verify', '--quiet', 'refs/heads/main'], { allowFail: true }).ok;
if (mainExists && git(['merge-base', '--is-ancestor', 'main', 'upstream/main'], { allowFail: true }).ok) {
  if (!has('--dry-run')) git(['branch', '-f', 'main', 'upstream/main']);
} else if (mainExists) {
  console.warn('Note: local main has commits upstream does not; left it alone.');
}

const incoming = git(['rev-list', '--count', `HEAD..${target}`]).out;
const forkOnly = git(['rev-list', '--count', '--no-merges', 'HEAD', '--not', 'upstream/main', target]).out;
console.log(`\n${branch}: ${forkOnly} fork commit(s) kept, ${incoming} upstream commit(s) incoming from ${target}.`);
if (incoming === '0') {
  console.log('Already up to date.');
  if (has('--dry-run')) process.exit(0);
  if (has('--verify')) verify();
  if (has('--push')) push(branch);
  process.exit(0);
}
console.log(git(['log', '--oneline', '--no-merges', '-20', `HEAD..${target}`]).out);
if (Number(incoming) > 20) console.log('...');

if (has('--dry-run')) {
  const preview = git(['merge-tree', '--write-tree', '--name-only', 'HEAD', target], { allowFail: true });
  const [, ...rest] = preview.out.split('\n');
  const blank = rest.indexOf('');
  const conflicted = (blank >= 0 ? rest.slice(0, blank) : rest).join('\n');
  console.log(preview.ok ? '\nDry run: merges cleanly.' : `\nDry run: conflicts expected in:\n${conflicted}`);
  process.exit(0);
}

// --- Merge -------------------------------------------------------------------

const before = git(['rev-parse', 'HEAD']).out;
const merge = git(['merge', '--no-edit', '-m', `chore(fork): sync with ${target}`, target], { allowFail: true });
if (!merge.ok) {
  const unresolved = git(['diff', '--name-only', '--diff-filter=U']).out;
  if (unresolved) {
    console.error(`\nConflicts to resolve (rerere replayed any it already knew):\n${unresolved}`);
    console.error('\nResolve them, then: git add <files> && git commit --no-edit');
    console.error('Or give up on this sync: git merge --abort');
    process.exit(1);
  }
  git(['commit', '--no-edit']);
}
const undoHint = `git reset --hard ${before.slice(0, 10)}`;
console.log(`\nMerged ${target} into ${branch}. Undo with: ${undoHint}`);

if (has('--verify')) verify(undoHint);
if (has('--push')) push(branch);
if (!has('--verify')) {
  console.log('\nNext:');
  console.log('  cargo check --workspace --all-targets && cargo test -p aionui-team');
  console.log('  then rebuild aioncore.exe and copy it into the AionUi fork');
}
