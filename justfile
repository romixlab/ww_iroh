set shell := ["bash", "-euo", "pipefail", "-c"]

# `just jobs=N <recipe>` caps build and test parallelism for that run; unset leaves CARGO_BUILD_JOBS and
# NEXTEST_TEST_THREADS as inherited, or at cargo's default (the CPU count)
jobs := ""
export CARGO_BUILD_JOBS := if jobs != "" { jobs } else { env_var_or_default('CARGO_BUILD_JOBS', num_cpus()) }
export NEXTEST_TEST_THREADS := if jobs != "" { jobs } else { env_var_or_default('NEXTEST_TEST_THREADS', 'num-cpus') }

# List the recipes
default:
    @just --list

# The tests, the doctests and the example, run. `--changed` is the same run: the whole suite takes seconds
test *flags:
    cargo nextest run --workspace --no-fail-fast
    cargo test --workspace --doc -q
    cargo run -q --example greet

# Format, manifest order, spelling, Clippy and rustdoc, warnings are errors; spirit_level where it is installed
lint:
    cargo fmt --check
    cargo sort --workspace --check
    typos
    cargo clippy --workspace --all-targets -- -D warnings
    cargo clippy -p ww_iroh --no-default-features -- -D warnings
    RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps
    @if command -v spl >/dev/null; then spl check; else echo "spl not installed: spl check skipped"; fi

# The dialling side for the browser. ring compiles C for it, so clang has to be there
wasm:
    cargo clippy -p ww_iroh --no-default-features --target wasm32-unknown-unknown -- -D warnings

# Format the Rust code and the manifests
fmt:
    cargo fmt
    taplo fmt

# Nothing to put on PATH: the repository is a library. Builds it as an installed program would
install:
    cargo build --profile deploy --locked -p ww_iroh

# Bring this checkout up to main and build it
deploy:
    @test -z "$(git status --porcelain)" || { echo "uncommitted changes:"; git status --short; exit 1; }
    git pull --ff-only origin main
    just install
