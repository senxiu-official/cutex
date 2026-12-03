# cutex contributor guide

cutex owns agent sessions, projects, Profiles, queues and the Agent Bus. Desktop and other clients use
the Management API. Use the matching client or runtime repository for work outside the daemon.

- Follow the Rust toolchain pinned in the repository. Start with the [README](README.md), including
  its private test home setup, and the [component guide](components/README.md) for adapter work.
- Run `cargo fmt --check`, `cargo clippy --all-targets --locked` and
  `cargo test --locked -- --test-threads=1` for the relevant changes.
- Use a marked private home and isolated ports for local daemon and integration tests.
- See [the install guide](https://github.com/senxiu-official/cutex-desktop/blob/release/docs/install/AGENT-INSTALL.md) for the public build and install entry points.
- Keep embedded migrations and schemas LF to preserve persisted-data compatibility.
