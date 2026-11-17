#!/usr/bin/env bash
# NewsFeeder installer: builds ./.venv from the pinned lock files and installs the package into it.
# Idempotent (safe to re-run). Never uses the system pip, never uses sudo, touches nothing outside this folder.
# Next step after it: ./setup.sh
set -euo pipefail

usage() {
  cat <<'USAGE'
Usage: ./install.sh [--no-mcp] [--no-postgres] [--with-postgres] [--with-tests] [--python PATH] [--dry-run] [-h]

  --no-mcp        skip requirements-mcp.lock and the [mcp] extra (the core runs without them)
  --no-postgres   skip requirements-postgres.lock and the [postgres] extra (only if you will use SQLite explicitly)
  --with-postgres accepted, does nothing: the PostgreSQL driver (psycopg 3) is installed by default; installs no server
  --with-tests    also install the [test] extra (pytest, respx)
  --python PATH   use this Python 3.12 interpreter to create .venv (default: python3.12 on PATH)
  --dry-run       print the steps without creating or installing anything
  -h, --help      this text
USAGE
}

NO_MCP=0; WITH_PG=1; WITH_TESTS=0; DRY=0; PY=""
while [ $# -gt 0 ]; do
  case "$1" in
    --no-mcp) NO_MCP=1 ;;
    --no-postgres) WITH_PG=0 ;;
    --with-postgres) WITH_PG=1 ;;
    --with-tests) WITH_TESTS=1 ;;
    --dry-run) DRY=1 ;;
    --python)
      [ $# -ge 2 ] || { echo "error: --python needs a path" >&2; exit 2; }
      PY="$2"; shift ;;
    -h|--help) usage; exit 0 ;;
    *) echo "error: unknown option: $1" >&2; usage >&2; exit 2 ;;
  esac
  shift
done

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
VENV="$ROOT/.venv"
cd "$ROOT"

say() { printf '%s\n' "$*"; }
run() { if [ "$DRY" = 1 ]; then say "[dry-run] $*"; else "$@"; fi; }

pyver() { "$1" -c 'import sys; print("%d.%d" % sys.version_info[:2])' 2>/dev/null || true; }

# ---- 1. find Python 3.12 ----------------------------------------------------------------------------------
if [ -n "$PY" ]; then
  [ -x "$PY" ] || command -v "$PY" >/dev/null 2>&1 || { echo "error: --python $PY not found or not executable" >&2; exit 1; }
  PY="$(command -v "$PY")"
else
  PY="$(command -v python3.12 || true)"
  if [ -z "$PY" ] && [ "$(pyver python3)" = "3.12" ]; then PY="$(command -v python3)"; fi
fi
if [ -z "$PY" ]; then
  cat >&2 <<'MSG'
error: Python 3.12 not found.
  macOS:          brew install python@3.12
  Debian/Ubuntu:  sudo apt install python3.12 python3.12-venv   (run by you; this script never uses sudo)
Then re-run ./install.sh, or point at an interpreter with: ./install.sh --python /path/to/python3.12
MSG
  exit 1
fi
if [ "$(pyver "$PY")" != "3.12" ]; then
  echo "error: $PY is Python $(pyver "$PY"), need 3.12 (see: ./install.sh --python PATH)" >&2
  exit 1
fi
say "python: $PY (3.12)"

DID=(); KEPT=()

# ---- 2. the virtual environment ---------------------------------------------------------------------------
if [ -x "$VENV/bin/python" ]; then
  say ".venv exists: kept"; KEPT+=(".venv")
else
  say "creating .venv"
  run "$PY" -m venv "$VENV"; DID+=("created .venv")
fi
VPY="$VENV/bin/python"
pip() { run "$VPY" -m pip "$@"; }     # always the venv's pip, never the system one

# ---- 3. dependencies from the pinned lock files ------------------------------------------------------------
LOCKS=(-r requirements.lock)
EXTRAS=""
if [ "$NO_MCP" = 0 ]; then LOCKS+=(-r requirements-mcp.lock); EXTRAS="mcp"; fi
if [ "$WITH_PG" = 1 ]; then
  [ -f requirements-postgres.lock ] || { echo "error: requirements-postgres.lock not found in $ROOT" >&2; exit 1; }
  LOCKS+=(-r requirements-postgres.lock); EXTRAS="${EXTRAS:+$EXTRAS,}postgres"
fi
[ "$WITH_TESTS" = 1 ] && EXTRAS="${EXTRAS:+$EXTRAS,}test"
say "installing pinned dependencies: ${LOCKS[*]}"
pip install --disable-pip-version-check "${LOCKS[@]}"; DID+=("installed locked dependencies")

# ---- 4. the package itself (editable) ----------------------------------------------------------------------
TARGET="."; [ -n "$EXTRAS" ] && TARGET=".[${EXTRAS}]"
say "installing newsfeeder (editable): $TARGET"
pip install --disable-pip-version-check --no-deps -e "$TARGET"; DID+=("installed newsfeeder -e $TARGET")
# --no-deps: the lock files already pinned everything; a bare resolve could pull newer versions.

# ---- 5. consistency check ----------------------------------------------------------------------------------
say "checking dependencies"
pip check; DID+=("pip check")

say ""
say "done$([ "$DRY" = 1 ] && echo ' (dry run: nothing was changed)')."
say "$([ "$DRY" = 1 ] && echo "would do" || echo "did"): $(IFS=';'; echo "${DID[*]-nothing}")"
say "left alone: ${KEPT[*]-nothing}; system Python, other projects, your data home (~/.newsfeeder) and shell profile"
[ "$NO_MCP" = 1 ] && say "mcp: skipped (--no-mcp); add later with: ./install.sh"
[ "$WITH_PG" = 0 ] && say "PostgreSQL driver: not installed (--no-postgres); PostgreSQL is the default backend, so choose SQLite explicitly: newsfeeder db use sqlite"
say ""
say "next step: ./setup.sh"
