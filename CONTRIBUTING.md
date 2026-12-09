# Contributing

Thanks for taking the time to look at this project. PRs welcome.

## Who can do what

| Action                                                        | Who          |
|---------------------------------------------------------------|--------------|
| Open issues, propose features, ask questions                  | Anyone       |
| Fork the repo + open PRs                                      | Anyone       |
| Merge PRs into `main`                                         | Maintainers  |
| Push tags / cut releases / publish to npm                     | Maintainers  |
| Edit GitHub Secrets (`NPM_TOKEN`, etc.)                       | Maintainers  |

Contributors **cannot publish** versions of this package. The release
flow requires:

1. Push access to `RenKoya1/claude-app-server` (to push a release tag).
2. The `NPM_TOKEN` repository secret (only set on this GitHub repo).

Both are restricted to repository maintainers. If you contributed a
change you want released, ping a maintainer in the PR.

## Setting up a dev environment

```bash
git clone https://github.com/<your-fork>/claude-app-server.git
cd claude-app-server
npm ci                         # root deps: Agent SDK + typescript/tsx/@types/node
npm run build                  # npm ci + tsc + cargo build --release + stage dist/
node bin/launcher.mjs          # run the wrapper locally
```

There is a single `package.json` at the repo root. The sidecar has no
manifest of its own: `sidecar/` is just `tsconfig.json` + `src/`, compiled
by `npm run build:sidecar` (`tsc -p sidecar/tsconfig.json`) into
`sidecar/dist/` (gitignored), and `scripts/build-local.sh` stages the
compiled JS into `dist/sidecar/`. Add sidecar dependencies to the root
`package.json` and commit the regenerated root `package-lock.json`. In a
checkout, `postinstall` skips the binary download (it detects `crates/`);
`npm run build` produces the binary instead.

Requirements:

- Node.js ≥ 18
- Rust toolchain (`rustup`)
- macOS or Linux (Windows untested)

## Before opening a PR

Run the same gates the release script runs:

```bash
# Type checks + tests
cargo check --workspace
npm run typecheck
npm run test:sidecar

# Build local artifacts (must leave `git status` clean)
./scripts/build-local.sh

# Smoke test (same requests as CLAUDE.md). Keep rollouts out of ~/.claude/sessions.
export CLAUDE_APP_SERVER_SESSIONS_DIR="$(mktemp -d)"
cat <<'EOF' > /tmp/cas_smoke.jsonl
{"id":1,"method":"initialize","params":{"clientInfo":{"name":"smoke","version":"0.0.0"}}}
{"method":"initialized","params":{}}
{"id":2,"method":"config/read"}
{"id":3,"method":"fs/createDirectory","params":{"path":"/tmp/cas_smoke"}}
{"id":4,"method":"fs/writeFile","params":{"path":"/tmp/cas_smoke/hello.txt","dataBase64":"aGVsbG8="}}
{"id":5,"method":"fs/readFile","params":{"path":"/tmp/cas_smoke/hello.txt"}}
{"id":6,"method":"command/exec","params":{"command":["echo","ok"]}}
{"id":7,"method":"thread/start","params":{"model":"claude-haiku-5-5"}}
{"id":8,"method":"thread/loaded/list"}
{"id":9,"method":"fs/remove","params":{"path":"/tmp/cas_smoke"}}
EOF
node bin/launcher.mjs < /tmp/cas_smoke.jsonl > /tmp/cas_smoke_out.jsonl
grep -c '"error"' /tmp/cas_smoke_out.jsonl   # MUST be 0

# Real turn (needs `claude login` or ANTHROPIC_API_KEY)
node scripts/verify-package.mjs --real --launcher bin/launcher.mjs

# Package contents (no node_modules / tests / sourcemaps; < 1 MB)
node scripts/check-pack.mjs
```

If you touched packaging (`package.json`, `bin/`, `scripts/postinstall.mjs`,
`scripts/build-local.sh`), also install the packed tarball the way the
`verify-package` CI job does:

```bash
REPO=$PWD T=darwin-arm64        # or linux-x64 / linux-arm64 / darwin-x64
npm pack --pack-destination /tmp
mkdir -p /tmp/cas-pkg && cd /tmp/cas-pkg && npm init -y > /dev/null
CLAUDE_APP_SERVER_SKIP_DOWNLOAD=1 npm install /tmp/renkoya1-claude-app-server-*.tgz
mkdir -p node_modules/@renkoya1/claude-app-server/dist/bin/$T
cp "$REPO/target/release/claude-app-server" node_modules/@renkoya1/claude-app-server/dist/bin/$T/
node "$REPO/scripts/verify-package.mjs" --launcher node_modules/.bin/claude-app-server
```

All checks must pass before requesting review. The release script
re-runs them (with a real turn) before publishing, and CI repeats the
installed-package check on linux-x64, linux-arm64 and darwin-arm64. If
anything is broken, the release is aborted.

## PR style

- Keep PRs focused. One feature / fix per PR.
- Match existing code style (Rust: `cargo fmt`; TS: project defaults).
- Update README.md / CLAUDE.md when behavior changes.
- For new JSON-RPC endpoints, also update the schema export in
  `crates/claude-app-server/src/schema_export.rs`.

## Anti-patterns (will be rejected on review)

- Skipping the smoke test or release gates.
- Committing `target/`, `node_modules/`, `dist/`, or `.env`.
- Hardcoding secrets in source.
- Changing wire protocol shape without bumping the minor or major
  version in the same PR.
- Adding `process.env.*` reads outside the documented variable list.
