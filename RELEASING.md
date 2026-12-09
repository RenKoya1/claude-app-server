# Releasing (maintainers only)

End users do not need this file. See [README.md](README.md) for install +
usage. Contributors should read [CONTRIBUTING.md](CONTRIBUTING.md). The
must-follow rules for agents live in [CLAUDE.md](CLAUDE.md).

## Access required

To cut a release you need **all** of the following. If you don't, stop:

- Push access to `RenKoya1/claude-app-server` `main` (to push commits + tags).
- npm publish credentials for CI: either this workflow configured as a
  trusted publisher on npmjs.com (preferred, see *Prerequisites*), or a
  current `NPM_TOKEN` repository secret.
- Local `gh` CLI authenticated to a GitHub account with the access above.
- Working Claude credentials on the release machine (`claude login` or
  `ANTHROPIC_API_KEY`): the pre-release smoke test runs a real turn.

Contributors **cannot** publish to npm. The npm token is repo-scoped, only
the CI workflow can read it, and the workflow only publishes on tag pushes
(or a maintainer's manual `publish=true` dispatch).

## Package layout

- The root `package.json` is the only npm manifest. It declares
  `@anthropic-ai/claude-agent-sdk` (exact pin) as a runtime dependency and
  `typescript` / `@types/node` / `tsx` as devDependencies. There is no
  `sidecar/package.json`; `sidecar/` holds only `tsconfig.json` and `src/`.
- The published tarball contains only `bin/launcher.mjs`,
  `dist/sidecar/*.js` (compiled sidecar), `scripts/postinstall.mjs`,
  `README.md`, `LICENSE` and `package.json`: a few tens of kB.
- `node_modules` is **never** shipped. npm installs the Agent SDK on the
  user's machine, including the native Claude CLI for their platform
  (`@anthropic-ai/claude-agent-sdk-<platform>-<arch>`, an
  optionalDependency of the SDK). `dist/sidecar/index.js` finds it via
  Node's normal upward `node_modules` lookup (works for npm's hoisted
  layout, global installs, npx and pnpm's `.pnpm` layout).
- The Rust binary is not in the tarball either: `postinstall` downloads
  `claude-app-server-<triple>.tar.gz` from the matching GitHub Release
  into `dist/bin/<triple>/`.

## Cutting a release

End-to-end release is a single command, run from a clean `main`:

```bash
npm run release patch          # 0.1.0 -> 0.1.1
npm run release minor          # 0.1.0 -> 0.2.0
npm run release major          # 0.1.0 -> 1.0.0
```

What this does locally (`scripts/release.mjs`):

1. Refuses unless the tree is clean and the branch is `main`.
2. `cargo check --workspace`.
3. `./scripts/build-local.sh`: root `npm ci --ignore-scripts`, `tsc`,
   `cargo build --release`, stage `dist/sidecar` (JS only) +
   `dist/bin/<triple>`.
4. `npm run typecheck` and `npm run test:sidecar`.
5. Smoke test against the freshly built launcher: the CLAUDE.md requests
   plus a real `turn/start` on `claude-haiku-5-5` that must reach
   `turn/completed` with status `completed` and an agent message within
   120 s. Rollouts go to a temp `CLAUDE_APP_SERVER_SESSIONS_DIR`.
6. `node scripts/check-pack.mjs`: npm pack file list (no `node_modules`,
   tests, sourcemaps or `dist/bin`) and a 1 MB tarball cap.
7. Re-checks the tree is clean, then `npm version <bump>` (commit + tag)
   and `git push --follow-tags`.

What GitHub Actions does once the tag lands
(`.github/workflows/release.yml`):

1. **build-rust**: matrix-builds the Rust binary for `darwin-arm64`,
   `darwin-x64`, `linux-x64`, `linux-arm64`.
2. **build-sidecar**: root `npm ci --ignore-scripts`, typecheck + tests,
   `tsc`, uploads the compiled `dist/sidecar` JS.
3. **verify-package** (linux-x64, linux-arm64, darwin-arm64): `npm pack`,
   installs the tarball into a fresh project with
   `CLAUDE_APP_SERVER_SKIP_DOWNLOAD=1`, copies in the freshly built Rust
   binary, and runs `scripts/verify-package.mjs`: a turn with a dummy API
   key. Passes when `turn/completed` arrives and the Claude CLI demonstrably
   started (the auth error is expected); fails on
   `Native CLI binary ... not found`, `EACCES`, `not found at`,
   `failed to launch`, or no `turn/completed`. `darwin-x64` is not
   verified (no native runner).
4. **publish** (needs all of the above): assembles `dist/`, packages the
   per-platform tarballs, re-runs `check-pack`, creates the GitHub Release
   (or re-uploads assets with `--clobber` if it already exists), then
   `npm publish --access public`.

## Dry runs and retries

Dispatch the workflow manually to build and verify without publishing:

```bash
gh workflow run release.yml --repo RenKoya1/claude-app-server --ref main
gh workflow run release.yml --repo RenKoya1/claude-app-server -f tag=v0.6.0   # build a tag, no publish
```

`publish` defaults to `false`, so a dispatch only runs build-rust,
build-sidecar, verify-package and the non-publishing parts of publish.

To retry a failed publish for an existing tag (e.g. npm publish failed
after the GitHub Release was created):

```bash
gh workflow run release.yml --repo RenKoya1/claude-app-server -f tag=v0.6.0 -f publish=true
```

`publish=true` requires `tag`; the version-vs-tag check still applies.
Never re-tag a published version.

## Prerequisites

One-time configuration on the GitHub repository:

- **npm trusted publishing (preferred)** — on npmjs.com, package
  `@renkoya1/claude-app-server` → Settings → Trusted Publisher → GitHub
  Actions: user `RenKoya1`, repository `claude-app-server`, workflow
  `release.yml`. The publish job (npm 11) then authenticates with its
  OIDC token; nothing expires.
- **Fallback: `NPM_TOKEN` repository secret** — a granular token with
  publish rights to `@renkoya1/claude-app-server`
  (https://www.npmjs.com/settings/renkoya1/tokens). npm write tokens
  expire (at most 90 days), so this needs renewing before each release
  that falls outside its lifetime. Add via:
  ```bash
  gh secret set NPM_TOKEN --repo RenKoya1/claude-app-server
  ```
- Default `GITHUB_TOKEN` (no setup needed) — used by `gh release`.

Local prerequisites:

- `gh` CLI authenticated against `github.com/RenKoya1` (`gh auth login`).
- Clean git working tree on `main`.
- Node ≥ 18 (22 recommended), Rust toolchain, Claude credentials.

## Variants

Preview the release flow (runs every check, then stops before
`npm version`):

```bash
npm run release patch -- --dry-run
```

Emergency hotfix without the live-turn smoke test (prints a loud warning;
violates the CLAUDE.md hard rule, so run the smoke test by hand before
announcing):

```bash
npm run release patch -- --skip-smoke
```

`--local` (bump, build the current platform and `npm publish` from the
laptop) still exists for dogfooding only. It must not be used for public
versions: no GitHub Release is created, so postinstall has nothing to
download on any machine.

## Verifying after publish

```bash
npm view @renkoya1/claude-app-server version           # should match the new tag
npm view @renkoya1/claude-app-server dist.unpackedSize # tens of kB
```

Fresh install with a real turn (from a checkout, against the published
version):

```bash
V=$(node -p "require('./package.json').version")
rm -rf /tmp/cas-check && mkdir /tmp/cas-check && (cd /tmp/cas-check && npm init -y > /dev/null && npm install "@renkoya1/claude-app-server@$V")
node scripts/verify-package.mjs --real --launcher /tmp/cas-check/node_modules/.bin/claude-app-server
du -sh /tmp/cas-check/node_modules
```

Expect `verify-package: PASS` with an agent message. On disk the install
is roughly 470 MB on darwin-arm64: ~400 MB is the SDK's native Claude CLI
for the platform, ~45 MB the SDK's peer dependencies that npm installs
automatically (`@anthropic-ai/sdk`, `@modelcontextprotocol/sdk`, `zod`),
~8 MB the Rust binary.

## Troubleshooting

- **CI stuck on a runner queue** — `macos-13` Intel runners are heavily
  contended. We cross-compile `darwin-x64` from `macos-14` to avoid the
  queue.
- **verify-package fails with `Native CLI binary ... not found`** — the
  SDK's platform package was not installed. Check that the SDK is still a
  `dependencies` entry (not bundled) and that nothing installs with
  `--omit=optional`.
- **`npm ci` fails on the Linux runners** — `package-lock.json` must list
  every `@anthropic-ai/claude-agent-sdk-*` and `@esbuild/*` platform entry.
  Regenerate it from scratch (no `node_modules`) if one is missing.
- **`npm publish` 401, or E404 on `PUT …/@renkoya1%2fclaude-app-server`**
  — npm could not authenticate: the trusted publisher is not configured
  and `NPM_TOKEN` is missing or expired (v0.6.0 hit this). Fix the
  credentials, then re-run publish for the existing tag: `gh workflow run
  release.yml --ref main -f tag=vX.Y.Z -f publish=true` (the GitHub
  Release step re-uploads assets if the release already exists).
- **`gh release` 403** — the workflow needs `permissions: contents:
  write`; check `.github/workflows/release.yml`.
- **check-pack fails** — something other than the launcher, compiled
  sidecar JS, postinstall and docs is in the tarball (usually
  `node_modules` or sourcemaps under `dist/sidecar`). Re-run
  `./scripts/build-local.sh`; it restages `dist/sidecar` from scratch.
- **Users report "claude-app-server binary not found"** — their package
  manager skipped postinstall (pnpm ≥ 10 and npm with strict
  `allowScripts` block dependency install scripts; `--ignore-scripts`), or
  the download failed. The launcher prints the fix:
  `node <package>/scripts/postinstall.mjs`.

## Release checklist

1. `git status` clean, on `main`.
2. `npm run release patch|minor|major` (runs every check in CLAUDE.md).
3. Watch CI: `gh run watch --repo RenKoya1/claude-app-server`. All
   verify-package legs must be green before publish runs.
4. Verify on npm: `npm view @renkoya1/claude-app-server version`.
5. Verify install: see "Verifying after publish" above.
