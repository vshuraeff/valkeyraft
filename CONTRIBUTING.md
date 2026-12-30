# How to work on ValkeyRaft

Report a vulnerability in private, as [SECURITY.md](SECURITY.md) says. For everything else, open an issue. For a large change, open it before you write the code.

## Before you start

- The branch is `master`. Make your branch from it and send the pull request to it.
- Read [docs/decisions.md](docs/decisions.md) in full before you change code. It is the contract. When the code and the contract differ, one of them has a defect: say which one.
- You need the Rust toolchain that [rust-toolchain.toml](rust-toolchain.toml) names. The stages `docker:*`, `image` and the scenarios need Docker, and the stage `monitoring` needs `promtool`. `bash ci/monitoring.sh` says where to get it.
- Cargo works without the network here. Run `cargo fetch --locked` once in a new clone.

## Tests

One command finds out what your change can affect, runs that, and leaves out what is green already on the same files:

```sh
cargo gate --base "$(git merge-base HEAD origin/master)"
```

The last line has to say `GREEN`. `--plan` shows what would run and why, and runs nothing. While you work, name the quick stages. They need no Docker:

```sh
cargo gate --base "$(git merge-base HEAD origin/master)" fmt gate-rules clippy doctest unit
```

- Name `sim` too when you change `crates/core`. It runs the simulator.
- The name of a scenario runs that scenario. The stages, the scenarios and their time limits are in [gate.toml](gate.toml).
- The log of each stage is in `target/gate/`.
- Do not repeat a red test until it is green. Find out why it was red: a defect of the product, a defect of the test, or a host that was too busy.
- Before a change gets to `master` and before a release, `cargo gate --full --slow` runs everything but a few measurements.

[docs/TESTING.md](docs/TESTING.md) (in Russian) explains the output and each test.

## A change

- One change does one thing. It holds the code, its tests, the text of the contract that it changes, and the rule for each new file in `gate.toml`.
- A test must be able to fail. Run it against the code without your repair and say in the pull request that it was red there.
- Correctness and the safety of the data come first, then what a client of Valkey expects, then simple code, then speed.
- A port from another project keeps its notice: name the source in a comment at the code and in [NOTICE](NOTICE), and add the full licence text to `licenses/` if it is not there yet.
- A new dependency needs a reason. `bash ci/deps.sh` checks its licence and source.
- Code, comments, commit messages and `docs/decisions.md` are in English. The texts in `docs/` that are in Russian stay in Russian. `README.md` is the leading text, and `README.ru.md` follows it.
- Say in a comment or a text only what a reader of this repository can look up here. `bash ci/public.sh` finds pointers to private pages, home paths, e-mail addresses, IP addresses and broken links.
- Add a line to `[Unreleased]` in [CHANGELOG.md](CHANGELOG.md) when a user or an operator notices the change.

## The rule for cluster levels

Two nodes must get the same data from the same log, also when one of them replays it later with a newer build. A **level** is a number for the set of rules that decide this. The present build has level 1 only.

These things belong to a level: the Lua texts that the node runs on its backend, the commands that create the first users, the settings and the profile that the node demands from a backend, and the verdict on a `WATCH`.

Tests hold the values of level 1: [guard.rs](crates/backend/src/applier/tests/guard.rs) the texts and constants, [recorded.rs](crates/server/src/store/tests/valkey/recorded.rs) a recorded log and its result, and [hello.rs](crates/server/tests/hello.rs) the first messages between two nodes. When one of them turns red:

- If you did not mean to change a rule, your change has a defect.
- If you did, and version 1.0.0 is not released, change the held values in the same commit and say why.
- From 1.0.0 on, the values of level 1 do not change any more. A new rule then needs a new level.

## Licence of a contribution

Unless you say otherwise, a contribution that you send for this repository is under the licence of ValkeyRaft, [MIT](LICENSE), without further conditions.
