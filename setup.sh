#!/usr/bin/env bash
# NewsFeeder setup wizard: a guided, re-runnable wrapper over the newsfeeder command line.
# Mechanism here, politics yours: nothing is a default. An empty answer (or an omitted flag) skips that step.
# Run ./install.sh first. See docs/install.md.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
NF="${NEWSFEEDER_BIN:-$ROOT/.venv/bin/newsfeeder}"

usage() {
  cat <<'USAGE'
Usage: ./setup.sh [options]

  --home DIR              data directory (default: the program's own: NEWSFEEDER_HOME or ~/.newsfeeder)
  --instance NAME         data set name (default: the program's own)
  --non-interactive       ask nothing; do only what the flags below say (no flag = no change)
  --backend sqlite|postgres   storage backend (PostgreSQL is the default; choose sqlite explicitly if you want it). Done first: settings are stored in the active backend
  --pg-dsn-file PATH      postgres: file holding the connection string (one line; copied to <home>/secrets, mode 600;
                          never printed). Without it the saved one is used, or the wizard asks (hidden input)
  --pg-create-database    postgres: create the database named in the connection string if it is missing
  --db-migrate            postgres: copy the existing SQLite data into PostgreSQL (verified; SQLite is kept)
  --contact EMAIL         your e-mail, sent to SEC in the User-Agent
  --allow-domain HOST     allow the crawler to fetch HOST (repeatable)
  --enable-source NAME:SECONDS   enable a source with your interval (repeatable; see: newsfeeder sources list)
  --enable-sources LIST:SECONDS  enable several shipped example sources at one interval, LIST = names and/or numbers from
                          'newsfeeder sources examples', comma-separated, or 'all' (every example that needs no key or url).
                          Repeatable. Interactive mode shows the same numbered menu
  --allow-source-domains  also allow the host of every source chosen with --enable-sources or the menu (the crawler fetches
                          only allowed hosts); the hosts are printed before anything changes
  --watch SYMBOL[:Name]   watch a symbol, optionally with a company name (repeatable)
  --token-file PATH       create a reader API token (name from --token-name) in this new file, mode 600
  --create-token          same, at <home>/secrets/<token-name>.token
  --token-name NAME       token name (default: mcp)
  --start                 start the daemon and check /v1/health
  --crawl-once            fetch every enabled source now (the only step that reads the network besides --start)
  --register-mcp          print the 'claude mcp add' command for the MCP server
  --register-mcp-run      also run it, if 'claude' is on PATH
  -h, --help              this text
USAGE
}

HOME_ARG=""; INSTANCE_ARG=""; NONINT=0; CONTACT=""; TOKEN_FILE=""; CREATE_TOKEN=0; TOKEN_NAME="mcp"
START=0; CRAWL=0; REG=0; REG_RUN=0
BACKEND=""; PG_DSN_FILE=""; PG_DSN=""; PG_CREATE=0; PG_MIGRATE=0
DOMAINS=(); SOURCES=(); WATCH=()
PICKS=(); ALLOW_SRC=0

need() { [ $# -ge 2 ] || { echo "error: $1 needs a value" >&2; exit 2; }; }
while [ $# -gt 0 ]; do
  case "$1" in
    --home) need "$@"; HOME_ARG="$2"; shift ;;
    --instance) need "$@"; INSTANCE_ARG="$2"; shift ;;
    --non-interactive) NONINT=1 ;;
    --backend) need "$@"; BACKEND="$2"; shift ;;
    --pg-dsn-file) need "$@"; PG_DSN_FILE="$2"; shift ;;
    --pg-create-database) PG_CREATE=1 ;;
    --db-migrate) PG_MIGRATE=1 ;;
    --contact) need "$@"; CONTACT="$2"; shift ;;
    --allow-domain) need "$@"; DOMAINS+=("$2"); shift ;;
    --enable-source) need "$@"; SOURCES+=("$2"); shift ;;
    --enable-sources) need "$@"; PICKS+=("$2"); shift ;;
    --allow-source-domains) ALLOW_SRC=1 ;;
    --watch) need "$@"; WATCH+=("$2"); shift ;;
    --token-file) need "$@"; TOKEN_FILE="$2"; shift ;;
    --create-token) CREATE_TOKEN=1 ;;
    --token-name) need "$@"; TOKEN_NAME="$2"; shift ;;
    --start) START=1 ;;
    --crawl-once) CRAWL=1 ;;
    --register-mcp) REG=1 ;;
    --register-mcp-run) REG=1; REG_RUN=1 ;;
    -h|--help) usage; exit 0 ;;
    *) echo "error: unknown option: $1" >&2; usage >&2; exit 2 ;;
  esac
  shift
done

if [ ! -x "$NF" ]; then
  echo "error: $NF not found; run ./install.sh first" >&2
  exit 1
fi

# pass-through arguments for every call of the program
GLOBAL=()
[ -n "$HOME_ARG" ] && GLOBAL+=(--home "$HOME_ARG")
[ -n "$INSTANCE_ARG" ] && GLOBAL+=(--instance "$INSTANCE_ARG")
nf() { "$NF" ${GLOBAL[@]+"${GLOBAL[@]}"} "$@"; }

abs() { case "$1" in "~"|"~/"*) set -- "$HOME${1#\~}" ;; esac; case "$1" in /*) printf '%s' "$1" ;; *) printf '%s/%s' "$PWD" "$1" ;; esac; }
if [ -n "$HOME_ARG" ]; then HOME_DIR="$(abs "$HOME_ARG")"
elif [ -n "${NEWSFEEDER_HOME:-}" ]; then HOME_DIR="$(abs "$NEWSFEEDER_HOME")"
else HOME_DIR="$HOME/.newsfeeder"; fi
DEFAULT_TOKEN_PATH="$HOME_DIR/secrets/$TOKEN_NAME.token"
INST="${INSTANCE_ARG:-${NEWSFEEDER_INSTANCE:-default}}"
SAVED_DSN="$HOME_DIR/secrets/postgres-$INST.dsn"

# ---- validation (before any change) ------------------------------------------------------------------------
EMAIL_RE='^[A-Za-z0-9._%+-]{1,64}@[A-Za-z0-9-]+(\.[A-Za-z0-9-]+)+$'
HOST_RE='^[a-z0-9]([a-z0-9-]*[a-z0-9])?(\.[a-z0-9]([a-z0-9-]*[a-z0-9])?)+$'
SRC_RE='^[a-z][a-z0-9_-]{0,39}$'
NUM_RE='^[0-9]+(\.[0-9]+)?$'
SYM_RE='^[A-Za-z][A-Za-z0-9.-]{0,9}$'
TNAME_RE='^[A-Za-z0-9][A-Za-z0-9_-]{0,39}$'

# each check prints an error and returns 1 when invalid
check_contact() {
  [[ ${#1} -le 120 && "$1" =~ $EMAIL_RE && "$1" != "newsfeeder@example.com" ]] || { echo "error: not an e-mail address (use your own): '$1'" >&2; return 1; }
}
check_host() {
  set -- "$(printf '%s' "$1" | tr '[:upper:]' '[:lower:]')"      # host names are case-insensitive
  [[ "$1" =~ $HOST_RE ]] || { echo "error: not a bare host name such as www.sec.gov: '$1'" >&2; return 1; }
}
check_source() {
  local name="${1%%:*}" secs="${1#*:}"
  [[ "$1" == *:* && "$name" =~ $SRC_RE ]] || { echo "error: give NAME:SECONDS, for example fed_press:900 (got '$1')" >&2; return 1; }
  [[ "$secs" =~ $NUM_RE ]] && awk "BEGIN{exit !($secs > 0)}" || { echo "error: seconds must be a positive number (got '$secs' for $name)" >&2; return 1; }
}
check_watch() {
  local sym="${1%%:*}" name=""
  [[ "$1" == *:* ]] && name="${1#*:}"
  [[ "$sym" =~ $SYM_RE ]] || { echo "error: not a symbol (letters, digits, . or -; up to 10): '$sym'" >&2; return 1; }
  if [ -n "$name" ]; then
    [[ ${#name} -ge 3 && ${#name} -le 60 && "$name" != *[[:cntrl:]]* ]] || { echo "error: a company name must be 3-60 characters: '$name'" >&2; return 1; }
  elif [[ "$1" == *: ]]; then
    echo "error: empty name after ':' in '$1'" >&2; return 1
  fi
}

# ---- interactive questions ---------------------------------------------------------------------------------
ask() {   # ask PROMPT -> ANSWER (empty on EOF)
  ANSWER=""
  printf '%s ' "$1" >&2
  IFS= read -r ANSWER || { ANSWER=""; echo >&2; }
  ANSWER="${ANSWER#"${ANSWER%%[![:space:]]*}"}"; ANSWER="${ANSWER%"${ANSWER##*[![:space:]]}"}"
}
ask_list() {   # ask_list ARRAYNAME CHECKFN PROMPT : one entry per line, empty line ends, invalid is re-asked
  local arr="$1" check="$2" prompt="$3"
  while :; do
    ask "$prompt"
    [ -z "$ANSWER" ] && return 0
    if "$check" "$ANSWER"; then eval "$arr+=(\"\$ANSWER\")"; fi
  done
}
ask_secret() {   # like ask, but the typed text is not echoed (a connection string holds a password)
  ANSWER=""
  printf '%s ' "$1" >&2
  if [ -t 0 ]; then read -rs ANSWER || true; else IFS= read -r ANSWER || true; fi
  echo >&2
  ANSWER="${ANSWER#"${ANSWER%%[![:space:]]*}"}"; ANSWER="${ANSWER%"${ANSWER##*[![:space:]]}"}"
}
yes_no() { ask "$1 [y/N]:"; [[ "$ANSWER" == [yY] || "$ANSWER" == [yY][eE][sS] ]]; }

# ---- the shipped example sources as a selectable list (`newsfeeder sources examples`; a label, never a default) ----
EX_NAME=(); EX_HOST=(); EX_SECS=(); EX_NEEDS=()
load_examples() {
  if [ ${#EX_NAME[@]} -gt 0 ]; then return 0; fi
  local n a h i k
  while IFS=$'\t' read -r n a h i k; do
    case "$n" in ""|"#"*) continue ;; esac
    EX_NAME+=("$n"); EX_HOST+=("$h"); EX_SECS+=("$i"); EX_NEEDS+=("$k")
  done < <(nf sources examples 2>/dev/null)
  [ ${#EX_NAME[@]} -gt 0 ] || { echo "error: could not read the shipped example sources ('newsfeeder sources examples')" >&2; return 1; }
}
show_examples() {
  local i note
  echo "Shipped example sources (example, not a recommendation; none is enabled until you choose it):"
  for ((i=0; i<${#EX_NAME[@]}; i++)); do
    note=""
    [ "${EX_NEEDS[$i]}" = key ] && note="  [needs your API key file]"
    [ "${EX_NEEDS[$i]}" = template ] && note="  [needs a url template you supply]"
    printf '  %2d) %-22s %-28s example every %ss%s\n' $((i + 1)) "${EX_NAME[$i]}" "${EX_HOST[$i]}" "${EX_SECS[$i]}" "$note"
  done
}
# resolve_picks LIST: names, numbers, ranges (3-6) or 'all' (every example that needs nothing) -> RESOLVED (indexes); 1 on a bad item
RESOLVED=()
resolve_picks() {
  local tok a b i j found
  RESOLVED=()
  for tok in $(printf '%s' "$1" | tr ',' ' '); do
    if [ "$tok" = all ]; then
      for ((i=0; i<${#EX_NAME[@]}; i++)); do if [ "${EX_NEEDS[$i]}" = "-" ]; then RESOLVED+=("$i"); fi; done
    elif [[ "$tok" =~ ^[0-9]+$ ]]; then
      [ "$tok" -ge 1 ] && [ "$tok" -le ${#EX_NAME[@]} ] || { echo "error: no example number $tok (1-${#EX_NAME[@]})" >&2; return 1; }
      RESOLVED+=("$((tok - 1))")
    elif [[ "$tok" =~ ^([0-9]+)-([0-9]+)$ ]]; then
      a="${BASH_REMATCH[1]}"; b="${BASH_REMATCH[2]}"
      [ "$a" -ge 1 ] && [ "$b" -ge "$a" ] && [ "$b" -le ${#EX_NAME[@]} ] || { echo "error: bad range '$tok' (1-${#EX_NAME[@]})" >&2; return 1; }
      for ((i=a; i<=b; i++)); do RESOLVED+=("$((i - 1))"); done
    else
      found=-1
      for ((i=0; i<${#EX_NAME[@]}; i++)); do [ "${EX_NAME[$i]}" = "$tok" ] && found=$i; done
      [ "$found" -ge 0 ] || { echo "error: no example source named '$tok'" >&2; return 1; }
      RESOLVED+=("$found")
    fi
  done
  return 0
}
# add_picks SECONDS: SOURCES gets NAME:SECONDS, and DOMAINS the hosts when asked (ALLOW_SRC=1); each at most once
add_picks() {
  local i j have h
  for i in ${RESOLVED[@]+"${RESOLVED[@]}"}; do
    have=0; for j in ${SOURCES[@]+"${SOURCES[@]}"}; do [ "${j%%:*}" = "${EX_NAME[$i]}" ] && have=1; done
    if [ "$have" = 0 ]; then SOURCES+=("${EX_NAME[$i]}:$1"); fi
    h="${EX_HOST[$i]}"
    if [ "$ALLOW_SRC" = 1 ] && [ "$h" != "-" ]; then
      have=0; for j in ${DOMAINS[@]+"${DOMAINS[@]}"}; do [ "$j" = "$h" ] && have=1; done
      if [ "$have" = 0 ]; then DOMAINS+=("$h"); fi
    fi
  done
}
# flags: --enable-sources LIST:SECONDS
for p in ${PICKS[@]+"${PICKS[@]}"}; do
  [[ "$p" == *:* ]] || { echo "error: give LIST:SECONDS, for example fed_monetary,sec_press:900 (got '$p')" >&2; echo "setup stopped: nothing was changed." >&2; exit 2; }
  load_examples || exit 2
  resolve_picks "${p%:*}" && check_source "x:${p##*:}" || { echo "setup stopped: nothing was changed." >&2; exit 2; }
  add_picks "${p##*:}"
done

if [ "$NONINT" = 0 ]; then
  echo "NewsFeeder setup. Nothing is a default: an empty answer skips a step. Re-run any time."
  echo "(data home: $HOME_DIR; instance: ${INSTANCE_ARG:-default})"
  echo
  if [ -z "$BACKEND" ]; then
    ask "Storage backend: 'postgres' (the default; needs a connection string) or 'sqlite' (explicit opt-in) (empty = skip):"
    BACKEND="$(printf '%s' "$ANSWER" | tr '[:upper:]' '[:lower:]')"
    if [ "$BACKEND" = "postgres" ] || [ "$BACKEND" = "postgresql" ]; then
      BACKEND=postgres
      ask_secret "PostgreSQL connection string, postgresql://USER:PASSWORD@HOST:5432/DBNAME (input hidden; empty = use the saved one, or skip):"
      PG_DSN="$ANSWER"
      if [ -n "$PG_DSN" ] || [ -e "$SAVED_DSN" ]; then
        yes_no "Create the database if it is missing? Needs a role that may" && PG_CREATE=1
        yes_no "Copy the data now in SQLite into PostgreSQL? Verified, SQLite is kept" && PG_MIGRATE=1
      fi
    fi
    echo
  fi
  if [ -z "$CONTACT" ]; then
    echo "SEC refuses clients without a contact address. It is sent in the User-Agent."
    while :; do
      ask "Your e-mail (empty = skip):"
      [ -z "$ANSWER" ] && break
      if check_contact "$ANSWER"; then CONTACT="$ANSWER"; break; fi
    done
  fi
  if [ ${#DOMAINS[@]} -eq 0 ] && [ ${#SOURCES[@]} -eq 0 ] && [ ${#PICKS[@]} -eq 0 ]; then
    echo
    if load_examples; then
      show_examples
      echo
      while :; do
        ask "Sources to enable: numbers, ranges, names or 'all' (every one that needs no key), comma-separated (empty = none):"
        [ -z "$ANSWER" ] && break
        if resolve_picks "$ANSWER" && [ ${#RESOLVED[@]} -gt 0 ]; then
          while :; do
            ask "Check them every how many seconds? One positive number, your choice (empty = cancel this pick):"
            [ -z "$ANSWER" ] && break
            if check_source "x:$ANSWER"; then
              secs="$ANSWER"
              hosts=""; for i in ${RESOLVED[@]+"${RESOLVED[@]}"}; do [ "${EX_HOST[$i]}" != "-" ] && hosts="$hosts ${EX_HOST[$i]}"; done
              hosts="$(printf '%s\n' $hosts | sort -u | tr '\n' ' ')"
              echo "These sources fetch from: ${hosts:-(nothing yet)}"
              yes_no "Also allow those hosts in the crawler's allow-list?" && ALLOW_SRC=1
              add_picks "$secs"
              break
            fi
          done
          break
        fi
      done
    fi
    echo
    nf domains list || true
    ask_list DOMAINS check_host "Another domain to allow, one per line (empty = done):"
    ask_list SOURCES check_source "Another source as NAME:SECONDS (your own interval for one source), one per line (empty = done):"
  fi
  if [ ${#WATCH[@]} -eq 0 ]; then
    echo
    ask_list WATCH check_watch "Symbol to watch as SYMBOL or SYMBOL:Company name (empty = done):"
  fi
  if [ -z "$TOKEN_FILE" ] && [ "$CREATE_TOKEN" = 0 ]; then
    echo
    echo "A reader token lets an agent or script read the news. It is written to a file (mode 600), never printed."
    ask "File for a token named '$TOKEN_NAME' (empty = skip; for example $DEFAULT_TOKEN_PATH):"
    TOKEN_FILE="$ANSWER"
  fi
  [ "$START" = 0 ] && yes_no "Start the daemon now?" && START=1
  [ "$CRAWL" = 0 ] && yes_no "Crawl the enabled sources once now (reads the network)?" && CRAWL=1
  [ "$REG" = 0 ] && yes_no "Show the command that registers the MCP server with Claude Code?" && REG=1
  echo
fi

# validate everything given by flags or answers; any error aborts before the first change
BAD=0
case "$BACKEND" in
  ""|sqlite|postgres) ;;
  postgresql) BACKEND=postgres ;;
  *) echo "error: backend '$BACKEND' is not valid (sqlite or postgres)" >&2; BAD=1 ;;
esac
if [ "$BACKEND" != "postgres" ] && { [ -n "$PG_DSN_FILE" ] || [ "$PG_CREATE" = 1 ] || [ "$PG_MIGRATE" = 1 ]; }; then
  echo "error: the --pg-* and --db-migrate options need --backend postgres" >&2; BAD=1
fi
if [ "$BACKEND" = "postgres" ] && [ "$BAD" = 0 ]; then
  if [ -n "$PG_DSN_FILE" ]; then
    PG_DSN_FILE="$(abs "$PG_DSN_FILE")"
    if [ -f "$PG_DSN_FILE" ]; then PG_DSN="$(head -n1 "$PG_DSN_FILE" | tr -d '\r')"
    else echo "error: --pg-dsn-file: $PG_DSN_FILE is not a file" >&2; BAD=1; fi
  fi
  if [ -z "$PG_DSN" ] && [ ! -e "$SAVED_DSN" ] && [ "$BAD" = 0 ]; then
    if [ "$NONINT" = 0 ]; then echo "no connection string given: the storage backend is left as it is."; BACKEND=""; PG_CREATE=0; PG_MIGRATE=0
    else echo "error: --backend postgres needs --pg-dsn-file (or a saved $SAVED_DSN)" >&2; BAD=1; fi
  fi
  if [ -n "$PG_DSN" ] && ! [[ "$PG_DSN" =~ ^postgres(ql)?:// || "$PG_DSN" =~ [a-z]+= ]]; then
    echo "error: the PostgreSQL connection string must be a postgresql:// URL or host=... dbname=... pairs (it is not shown here)" >&2; BAD=1
  fi
fi
[ -n "$CONTACT" ] && { check_contact "$CONTACT" || BAD=1; }
for ((i=0; i<${#DOMAINS[@]}; i++)); do DOMAINS[$i]="$(printf '%s' "${DOMAINS[$i]}" | tr '[:upper:]' '[:lower:]')"; done
for d in ${DOMAINS[@]+"${DOMAINS[@]}"}; do check_host "$d" || BAD=1; done
for s in ${SOURCES[@]+"${SOURCES[@]}"}; do check_source "$s" || BAD=1; done
for w in ${WATCH[@]+"${WATCH[@]}"}; do check_watch "$w" || BAD=1; done
if [ -n "$TOKEN_FILE$([ "$CREATE_TOKEN" = 1 ] && echo x)" ]; then
  [[ "$TOKEN_NAME" =~ $TNAME_RE ]] || { echo "error: bad token name '$TOKEN_NAME'" >&2; BAD=1; }
fi
if [ ${#SOURCES[@]} -gt 0 ]; then
  # the shipped examples need no database (so this works before --backend has been applied); stored sources are added when readable
  KNOWN="$({ nf sources examples 2>/dev/null | sed -nE 's/^([a-z][a-z0-9_-]*)\t.*/\1/p'
            nf sources list 2>/dev/null | sed -nE 's/^ *([a-z][a-z0-9_-]*) +[a-z0-9_]+ +(enabled|disabled|example) .*/\1/p'; } || true)"
  for s in ${SOURCES[@]+"${SOURCES[@]}"}; do
    printf '%s\n' "$KNOWN" | grep -qx -- "${s%%:*}" || { echo "error: unknown source '${s%%:*}'; known: $(echo $KNOWN)" >&2; BAD=1; }
  done
fi
if [ "$BAD" = 1 ]; then echo "setup stopped: nothing was changed." >&2; exit 2; fi

# ---- apply -------------------------------------------------------------------------------------------------
RC=0
step() { echo "-> newsfeeder $*"; }
if [ "$BACKEND" = "sqlite" ]; then
  step db use sqlite; nf db use sqlite
elif [ "$BACKEND" = "postgres" ]; then
  echo "-> storage backend: postgres (the connection string is passed on stdin and not shown)"
  dsn_in() { if [ -n "$PG_DSN" ]; then printf '%s\n' "$PG_DSN"; else head -n1 "$SAVED_DSN"; fi; }
  if [ "$PG_CREATE" = 1 ]; then
    dsn_in | nf db prepare --dsn-stdin --create-database || { echo "error: PostgreSQL preparation failed (see above); nothing else was changed" >&2; exit 1; }
  fi
  dsn_in | nf db test --dsn-stdin || { echo "error: cannot use that PostgreSQL connection; nothing else was changed" >&2; exit 1; }
  if [ -n "$PG_DSN" ]; then dsn_in | nf db use postgres --dsn-stdin; else nf db use postgres; fi
  if [ "$PG_MIGRATE" = 1 ]; then
    if [ -e "$HOME_DIR/instances/$INST/news.db" ]; then
      nf db migrate --from sqlite --to postgres || { echo "error: migration failed or the target is not empty (nothing was lost; SQLite is untouched)" >&2; exit 1; }
    else echo "no SQLite data to copy ($HOME_DIR/instances/$INST/news.db does not exist)"; fi
  fi
fi
[ -n "$CONTACT" ] && { step contact set "$CONTACT"; nf contact set "$CONTACT"; }
for d in ${DOMAINS[@]+"${DOMAINS[@]}"}; do step domains allow "$d"; nf domains allow "$d"; done
for s in ${SOURCES[@]+"${SOURCES[@]}"}; do step sources enable "${s%%:*}" --interval "${s#*:}"; nf sources enable "${s%%:*}" --interval "${s#*:}"; done
for w in ${WATCH[@]+"${WATCH[@]}"}; do
  if [[ "$w" == *:* ]]; then step watch add "${w%%:*}" "${w#*:}"; nf watch add "${w%%:*}" "${w#*:}"
  else step watch add "$w"; nf watch add "$w"; fi
done

TOKEN_PATH=""
if [ -n "$TOKEN_FILE" ]; then TOKEN_PATH="$(abs "$TOKEN_FILE")"
elif [ "$CREATE_TOKEN" = 1 ]; then TOKEN_PATH="$DEFAULT_TOKEN_PATH"; fi
if [ -n "$TOKEN_PATH" ]; then
  if [ -e "$TOKEN_PATH" ]; then
    echo "token file $TOKEN_PATH already exists: left alone (remove it first, or use 'newsfeeder tokens rotate')"
  else
    step tokens create "$TOKEN_NAME" --ttl 30d --file "$TOKEN_PATH"; nf tokens create "$TOKEN_NAME" --ttl 30d --file "$TOKEN_PATH"
  fi
fi

if [ "$START" = 1 ]; then
  step start
  OUT="$(nf start 2>&1)" && echo "$OUT" || { echo "$OUT"; case "$OUT" in *"already runs"*) ;; *) RC=1 ;; esac; }
fi
if [ "$CRAWL" = 1 ]; then step crawl once; nf crawl once || { echo "crawl once did not succeed (see above)"; RC=1; }; fi

# ---- summary and next commands -----------------------------------------------------------------------------
echo
echo "== status =="
nf db status || true
nf status || RC=1
echo

OPTS=""
[ -n "$HOME_ARG" ] && OPTS+=" --home $(printf '%q' "$HOME_DIR")"
[ -n "$INSTANCE_ARG" ] && OPTS+=" --instance $(printf '%q' "$INSTANCE_ARG")"
CMD="$(printf '%q' "$ROOT/.venv/bin/newsfeeder")$OPTS"
echo "Next commands:"
echo "  start the daemon:  $CMD start        (foreground: $CMD run; stop: $CMD stop)"
echo "  crawl once:        $CMD crawl once"
echo "  read the news:     $CMD news --window 1d"
echo "  REST:              curl -H \"Authorization: Bearer \$TOKEN\" http://127.0.0.1:<port>/v1/news?window=1d   (see: $CMD tokens create NAME --ttl 30d)"

if [ "$REG" = 1 ]; then
  MCP_CMD="claude mcp add newsfeeder -- $CMD"
  [ -n "$TOKEN_PATH" ] && [ "$TOKEN_PATH" != "$HOME_DIR/secrets/mcp.token" ] && MCP_CMD+=" mcp --token-file $(printf '%q' "$TOKEN_PATH")" || MCP_CMD+=" mcp"
  echo
  echo "Register the MCP server with Claude Code:"
  echo "  $MCP_CMD"
  if [ "$REG_RUN" = 1 ]; then
    if command -v claude >/dev/null 2>&1; then
      eval "$MCP_CMD" || { echo "claude mcp add failed"; RC=1; }
    else
      echo "  'claude' is not on PATH: run the command above where it is installed"
    fi
  fi
fi
exit $RC
