# Common dev commands. Run `just` to list them. Expects the flake's tools
# (direnv, or `nix develop`); see README.md.

# Use the workspace venv directly rather than `uv run`: at the workspace root,
# `uv run` would sync only the root project and uninstall the packages.
export VIRTUAL_ENV := justfile_directory() / ".venv"
export PATH := VIRTUAL_ENV / "bin" + ":" + env("PATH")

core := "packages/tkati-core"

# List recipes
default:
    @just --list --unsorted

# Install/refresh the workspace venv (rebuilds the Rust extension when it changed)
sync:
    uv sync --all-packages

# Start Redpanda and ClickHouse, waiting until healthy
up:
    docker compose up -d --wait

# Stop the services (keeps their data)
down:
    docker compose down

# Stop the services and wipe their data
reset:
    docker compose down -v

# Run pytest; pass paths/flags to narrow it (needs `just up`), e.g. `just test packages/tkati-core -k consumer`
test *args="packages":
    pytest {{ args }}

# ruff
lint:
    ruff check packages

# ty
typecheck:
    ty check packages

# rustfmt check, clippy and cargo test for the native extension
rust:
    cd {{ core }} && cargo fmt --check
    cd {{ core }} && cargo clippy --all-targets -- -D warnings
    cd {{ core }} && cargo test

# Apply ruff autofixes and rustfmt
fix:
    ruff check --fix packages
    cd {{ core }} && cargo fmt

# Everything CI checks that needs no services
check: lint typecheck rust

# Everything CI runs: static checks, then the test suite (starts the services)
ci: check up test

# Broker-free JSON codec benchmark
bench:
    python {{ core }}/benchmarks/bench_kafka_json.py
