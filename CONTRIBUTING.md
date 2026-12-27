# Contributing to the Trino plugin

## Pick an issue

Start with the [featured starter issues](./README.md#start-here-contributing).
If you plan to work on one, leave a comment so others know. If you get stuck,
post the command you ran and what happened. Draft PRs are welcome.

## Build and test

Fork the repository on GitHub, clone your fork, and create a branch for your
change. Documentation-only changes don't require Rust, Docker, or Tabularis.

For Rust changes, install [Rust with rustup](https://rustup.rs/) and run the
following from the repository root:

```sh
cargo build --locked
cargo test --locked --test client_protocol all_columns_batch
```

The second command runs tests in `tests/client_protocol.rs` whose names match
`all_columns_batch`. Replace the filter with the test you're working on.
Before opening a Rust PR, run the same checks as CI:

```sh
cargo fmt --all --check
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked --all-targets
```

### Live Trino checks

Cargo tests don't require Docker or a live Trino server. If your change depends
on live Trino behavior, use the Docker fixture in
[Development and Testing](./README.md#development-and-testing) and run
`./scripts/e2e-fixture-test.sh`. For changes that affect the desktop app, see
[the manual test plan](./MANUAL_TEST_PLAN.md).

## Open a pull request

Keep your PR focused on one issue. Link it, explain what changed, and list the
checks you ran. If live Trino or desktop behavior is relevant, say whether you
verified it. If you're opening a draft, tell us what you'd like help with.
