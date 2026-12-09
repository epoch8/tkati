# tkati

Kafka → ClickHouse streaming pipeline nodes. The workspace packages live under
[`packages/`](packages/).

## Development environment

The toolchain comes from a Nix flake ([`flake.nix`](flake.nix)), and the
backing services (Redpanda, ClickHouse) run in Docker
([`docker-compose.yml`](docker-compose.yml)).

### Prerequisites

- [Nix](https://nixos.org/download/) with flakes enabled
  (`experimental-features = nix-command flakes` in `~/.config/nix/nix.conf`).
- [direnv](https://direnv.net/) hooked into your shell (optional, recommended).
- Docker with the compose plugin, for the services.

### First time

```sh
direnv allow                 # or: nix develop
just sync                    # uv sync --all-packages; first run compiles librdkafka: a few minutes
just up                      # Redpanda on :9092, ClickHouse on :8123/:9000
```

With direnv the shell loads whenever you `cd` into the repo; without it, run
`nix develop` each time. The shell provides Python 3.13, uv, the Rust toolchain
(cargo, clippy, rustfmt, rust-analyzer), just, jj, gh, claude-code and `clickhouse`
(for `clickhouse local` / `clickhouse client`). It activates `.venv`, so
`pytest`, `ruff`, `ty` and `python` work without `uv run`.

### Day to day

Common commands are in the [`Justfile`](Justfile); `just` lists them.

```sh
just sync                # after pulling, or after Rust/pyproject changes
just up                  # start services (needed by the tests)
just test                # whole suite; narrow it: just test packages/tkati-core -k consumer
just check               # ruff, ty, rustfmt/clippy/cargo test: CI's static checks
just ci                  # check + up + test
just fix                 # ruff --fix and cargo fmt
just down                # stop services (`just reset` also wipes their data)
nix flake update         # bump the toolchain (commits a new flake.lock)
```

### VS Code

Install the recommended extensions (`.vscode/extensions.json`), in particular
`mkhl.direnv`. It loads the flake's environment into VS Code's extension host
and integrated terminals, so the Python, ty, ruff and rust-analyzer extensions
use the same tools as your shell. Open the folder directly; there is no
container to reopen in.

- Run `direnv allow` once (in a terminal, or with the extension's
  "direnv: Allow .envrc" command) — nothing loads until you do.
- The workspace sets `direnv.restart.automatic`, so the extension host
  restarts by itself once the environment loads, and again after
  `flake.nix`/`flake.lock` change. Extensions that started before that would
  otherwise keep the old environment.
- The status bar's direnv item shows the number of changed variables; if it
  shows an error, run "direnv: Reload environment" or check the output panel
  ("direnv").

### Faster reloads: nix-direnv (recommended)

direnv's built-in `use flake` re-evaluates the flake whenever the environment
reloads. [nix-direnv](https://github.com/nix-community/nix-direnv) caches it
(instant reloads, and protects the environment from `nix-collect-garbage`).
`.envrc` uses it automatically once it is installed:

```sh
nix profile add nixpkgs#nix-direnv
echo 'source $HOME/.nix-profile/share/nix-direnv/direnvrc' >> ~/.config/direnv/direnvrc
```

### CI

The `test-*.yml` workflows use the same setup: they install Nix, load the
flake's lean `ci` shell (Python, uv, Rust, just; no editor or interactive
tools), and start the services from `docker-compose.yml`. A toolchain change
in `flake.nix`/`flake.lock` therefore applies to CI and local dev at once, and
`nix develop .#ci` gives you that exact shell. The Nix store is cached between
runs with `nix-community/cache-nix-action`, keyed on `flake.nix`/`flake.lock`.
Publishing still builds wheels with maturin-action's manylinux containers.

### Notes

- uv is pinned to the Nix Python (`UV_PYTHON`, `UV_PYTHON_DOWNLOADS=never`).
  `LD_LIBRARY_PATH` points at Nix's `libstdc++`/`zlib` so prebuilt wheels
  (pyarrow, …) load, which also makes the shell work on NixOS. Through direnv
  this applies to everything VS Code starts; it needs glibc ≥ 2.38 on the host.
- The shell unsets build-only variables that `mkShell` exports (`PYTHONPATH`,
  `SOURCE_DATE_EPOCH`, a throwaway `TMPDIR`, …) so they don't leak into the
  editor. See the comment in `flake.nix`'s `shellHook`.
- `ktea` is not in nixpkgs; install it separately if you use it.
