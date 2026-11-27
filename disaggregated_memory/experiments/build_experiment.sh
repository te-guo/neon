#!/usr/bin/env bash
# Build only. This script never starts services or connects to experiment hosts.
set -euo pipefail
SCRIPT_DIR=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
NEON_SOURCE=$(cd "$SCRIPT_DIR/../.." && pwd)
PG_SOURCE=/home/guo777/postgres-neon
INSTALL_ROOT=/home/guo777/.local/neon-dm-exp
JOBS=8
KIND=all
EXECUTE=false
while (($#)); do
    case "$1" in
        --neon-source) NEON_SOURCE=$2; shift 2 ;;
        --pg-source) PG_SOURCE=$2; shift 2 ;;
        --install-root) INSTALL_ROOT=$2; shift 2 ;;
        --jobs) JOBS=$2; shift 2 ;;
        --kind) KIND=$2; shift 2 ;;
        --execute) EXECUTE=true; shift ;;
        -h|--help)
            echo 'build_experiment.sh [--kind all|memory] [--install-root PATH] [--neon-source PATH] [--pg-source PATH] [--jobs 8] [--execute]'
            echo 'Default: print commands. --execute builds locally; it does not deploy or run experiments.'
            exit 0 ;;
        *) echo "unknown argument: $1" >&2; exit 2 ;;
    esac
done
[[ $KIND == all || $KIND == memory ]]
[[ $JOBS =~ ^[1-9][0-9]*$ ]]
[[ $INSTALL_ROOT == /* && $NEON_SOURCE == /* && $PG_SOURCE == /* ]]

run() {
    printf '+ '; printf '%q ' "$@"; printf '\n'
    if $EXECUTE; then "$@"; fi
}
run_in() {
    local directory=$1
    shift
    printf '+ (cd %q && ' "$directory"; printf '%q ' "$@"; printf ')\n'
    if $EXECUTE; then (cd "$directory" && "$@"); fi
}

if [[ $KIND == memory ]]; then
    run make -C "$NEON_SOURCE/disaggregated_memory" -j"$JOBS" all \
        BUILD_DIR="$INSTALL_ROOT/dm-bin" PG_CONFIG="${PG_CONFIG:-/usr/bin/pg_config}"
    exit 0
fi

export CARGO_TARGET_DIR="$INSTALL_ROOT/cargo-target"
export POSTGRES_INSTALL_DIR="$INSTALL_ROOT/pg_install"
export CARGO_INCREMENTAL=0
export CARGO_BUILD_JOBS="$JOBS"
export RUSTFLAGS='-Cforce-frame-pointers=yes -Clink-arg=-fuse-ld=lld'

run mkdir -p "$INSTALL_ROOT/build/pg14" "$POSTGRES_INSTALL_DIR"
if $EXECUTE; then
    # A link to this installation is needed by postgres_ffi's PG14 bindings.
    if [[ -e $POSTGRES_INSTALL_DIR/v14 || -L $POSTGRES_INSTALL_DIR/v14 ]]; then
        [[ $(readlink -f "$POSTGRES_INSTALL_DIR/v14") == "$INSTALL_ROOT/pg14" ]] || {
            echo 'pg_install/v14 points elsewhere; choose a fresh installation root' >&2; exit 1;
        }
    else
        ln -s "$INSTALL_ROOT/pg14" "$POSTGRES_INSTALL_DIR/v14"
    fi
else
    run ln -s "$INSTALL_ROOT/pg14" "$POSTGRES_INSTALL_DIR/v14"
fi
run_in "$INSTALL_ROOT/build/pg14" "$PG_SOURCE/configure" \
    --prefix="$INSTALL_ROOT/pg14" --with-openssl CFLAGS='-O2 -fsigned-char'
run make -C "$INSTALL_ROOT/build/pg14" -j"$JOBS"
run make -C "$INSTALL_ROOT/build/pg14" install

# Fork-relative ../postgres.git would resolve to te-guo/postgres (OpenAurora).
# Pin these submodule URLs locally; do not change .gitmodules or branch pins.
for version in v15 v16 v17; do
    run git -C "$NEON_SOURCE" config "submodule.vendor/postgres-$version.url" \
        https://github.com/neondatabase/postgres.git
done
run git -C "$NEON_SOURCE" submodule update --init vendor/postgres-v15 vendor/postgres-v16 vendor/postgres-v17

# Neon needs real PG15/16/17 FFI headers even though the compute runs PG14.
run_in "$NEON_SOURCE" make -j"$JOBS" postgres-headers-install \
    'POSTGRES_VERSIONS=v15 v16 v17' POSTGRES_INSTALL_DIR="$POSTGRES_INSTALL_DIR" \
    BUILD_DIR="$INSTALL_ROOT/build/ffi" PG_CONFIGURE_OPTS=--with-openssl 'PG_CFLAGS=-O2 -fsigned-char'
# libs/walproposer also needs PG17's static libraries. Its Rust build script
# looks specifically in <neon source>/build/walproposer-lib.
run_in "$NEON_SOURCE" make -j"$JOBS" walproposer-lib \
    'POSTGRES_VERSIONS=v17' BUILD_TYPE=release POSTGRES_INSTALL_DIR="$POSTGRES_INSTALL_DIR" \
    PG_CONFIGURE_OPTS=--with-openssl 'PG_CFLAGS=-O2 -fsigned-char' \
    CARGO_BUILD_FLAGS=--locked CARGO_PROFILE=--profile=release-no-debug \
    NEON_CARGO_ARTIFACT_TARGET_DIR="$CARGO_TARGET_DIR/release-no-debug"
run_in "$NEON_SOURCE" cargo build --locked --profile release-no-debug \
    -p pageserver -p safekeeper -p storage_broker -p storage_controller \
    -p control_plane -p compute_tools -p endpoint_storage -p communicator
run mkdir -p "$INSTALL_ROOT/build/pgxn"
run_in "$INSTALL_ROOT/build/pgxn" make -j"$JOBS" -f "$NEON_SOURCE/pgxn/Makefile" install \
    PG_CONFIG="$INSTALL_ROOT/pg14/bin/pg_config" \
    NEON_CARGO_ARTIFACT_TARGET_DIR="$CARGO_TARGET_DIR/release-no-debug" \
    CARGO_BUILD_FLAGS=--locked CARGO_PROFILE=--profile=release-no-debug
run make -C "$NEON_SOURCE/disaggregated_memory" -j"$JOBS" all \
    BUILD_DIR="$INSTALL_ROOT/dm-bin" PG_CONFIG="$INSTALL_ROOT/pg14/bin/pg_config"

if $EXECUTE; then
    mkdir -p "$INSTALL_ROOT/build-info"
    git -C "$NEON_SOURCE" rev-parse HEAD > "$INSTALL_ROOT/build-info/neon.commit"
    git -C "$NEON_SOURCE" diff HEAD --binary > "$INSTALL_ROOT/build-info/neon.patch"
    git -C "$PG_SOURCE" rev-parse HEAD > "$INSTALL_ROOT/build-info/postgres.commit"
    git -C "$PG_SOURCE" diff HEAD --binary > "$INSTALL_ROOT/build-info/postgres.patch"
    git -C "$NEON_SOURCE" submodule status > "$INSTALL_ROOT/build-info/submodules.txt"
    "$INSTALL_ROOT/pg14/bin/pg_config" --version --configure > "$INSTALL_ROOT/build-info/postgres.txt"
    "$INSTALL_ROOT/pg14/bin/postgres" --version
    echo "Build completed in $INSTALL_ROOT. No services started."
fi
