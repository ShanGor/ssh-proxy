# Repository Guidelines

## Project Structure & Module Organization
`ssh-proxy` is a single Rust crate. Main application code lives in `src/`: `main.rs` handles CLI and startup, `config.rs` loads TOML config, `control.rs` exposes the local mode-switch API, `gfwlist.rs` imports rules, `proxy/` contains HTTP, SOCKS5, and routing logic, `ssh/` manages tunnel connections, and `utils/` holds relay, signal, and TCP helpers. Extra binaries live in `src/bin/`, currently `russh_smoke.rs` for low-level SSH forwarding checks. Runtime examples and docs are in `config.example.toml`, `README.md`, and `SPEC.md`.

## Build, Test, and Development Commands
Use Cargo directly:

- `cargo build --release`: build the production binary at `target/release/ssh-proxy`.
- `cargo run -- -c config.toml`: run the proxy with a local config file.
- `cargo run -- import -c config.toml --gfw gfwlist.txt`: import GFWList rules into `tunnel_rules`.
- `cargo test`: run unit tests in `gfwlist`, `proxy::routing`, and `utils::relay`.
- `cargo check`: fast compile validation during development.
- `cargo fmt` and `cargo clippy --all-targets -- -D warnings`: format and lint before opening a PR.

## Coding Style & Naming Conventions
Follow Rust 2021 defaults and `rustfmt` formatting with 4-space indentation. Prefer small modules with explicit responsibilities and keep async boundaries clear. Use `snake_case` for functions, modules, and fields, `PascalCase` for types and enums, and descriptive names like `RoutingState` or `TunnelPolicy`. Use `anyhow::Context` on fallible operations so startup and network failures stay diagnosable.

## Development Workflow
For behavior changes or new features, update `SPEC.md` first so the intended contract is explicit before code changes begin. Write or extend tests before implementation, then make the code change to satisfy those tests. Update `README.md` only after the implementation is complete so usage and operational notes match shipped behavior.

## Testing Guidelines
Tests are currently colocated with implementation under `#[cfg(test)]`; follow that pattern for new coverage. Prefer focused unit tests for parsing, routing, and relay behavior, and use `#[tokio::test]` for async paths. Add or update tests before implementation for every logic change, especially around proxy routing, config parsing, and tunnel lifecycle edge cases.

## Commit & Pull Request Guidelines
Current history uses short, imperative commit subjects such as `Initial commit` and `Enrich the usage for import rules`. Keep subjects concise, capitalized, and specific. PRs should describe behavior changes, list validation commands run, and note config or operational impact. Include sample config snippets or curl examples when changing proxy behavior or the control API.

## Security & Configuration Tips
Do not commit real `config.toml`, `config-win.toml`, private keys, or imported rule dumps; use `config.example.toml` for examples. Keep secrets in ignored local files, and document any new network-facing defaults in `README.md` after the implementation lands.
