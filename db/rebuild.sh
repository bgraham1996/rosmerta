#!/usr/bin/env bash
# =============================================================================
# rebuild.sh — create rosmerta's full schema in an EMPTY PostgreSQL database.
# =============================================================================
# Applies the fresh-create bundle in order:
#   1. db/init.sql               core market data (stocks, price_bars, dividends,
#                                fundamentals, stock_tags, fetch_log, views)
#   2. db/create/watchlists.sql  watchlist_members + v_watchlists
#   3. db/create/portfolio.sql   transaction / trade / transfer / position / cash_transaction / opening_lot
# The result matches the live schema (checked against rosmerta__prod with
# pg_dump --schema-only on 2026-12-15). See db/README.md.
#
# Connection settings come from the project's .env (same vars db_config.py
# reads): DB_HOST, DB_PORT, DB_NAME, DB_USER, DB_PASS. Override any of them on
# the command line, e.g.:
#
#   DB_NAME=stocks_dev ./db/rebuild.sh    # target another database
#   DB_HOST=localhost ./db/rebuild.sh
#
# Safety: this script does NOT create the database or role and never drops
# anything. It refuses to run unless the target database has no tables in the
# public schema, so it cannot be pointed at prod by mistake. Create an empty
# database first, e.g.:
#
#   createdb -h <host> -U postgres -O stock_user stocks_new
#
# Existing databases are upgraded with the files in db/db_scripts/migrations/,
# not with this script.
# =============================================================================
set -euo pipefail

# Resolve paths relative to this script so it works from any cwd.
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"

# Load .env (DB_* vars) without clobbering values already set in the environment.
ENV_FILE="$ROOT_DIR/.env"
if [[ -f "$ENV_FILE" ]]; then
  while IFS='=' read -r key val; do
    [[ "$key" =~ ^[A-Za-z_][A-Za-z0-9_]*$ ]] || continue   # skip blanks/comments
    [[ -n "${!key:-}" ]] && continue                       # don't override the environment
    val="${val%\"}"; val="${val#\"}"; val="${val%\'}"; val="${val#\'}"
    printf -v "$key" '%s' "$val"
    export "$key"
  done < "$ENV_FILE"
fi

DB_HOST="${DB_HOST:-localhost}"
DB_PORT="${DB_PORT:-5432}"
DB_NAME="${DB_NAME:-stocks}"
DB_USER="${DB_USER:-stock_user}"
export PGPASSWORD="${DB_PASS:-}"

PSQL=(psql -v ON_ERROR_STOP=1 -h "$DB_HOST" -p "$DB_PORT" -U "$DB_USER" -d "$DB_NAME")

# Fresh-create bundle, in dependency order (init.sql first: the others
# reference stocks).
FILES=(
  "db/init.sql"
  "db/create/watchlists.sql"
  "db/create/portfolio.sql"
)

echo "Creating rosmerta schema → ${DB_USER}@${DB_HOST}:${DB_PORT}/${DB_NAME}"

existing="$("${PSQL[@]}" -Atc \
  "SELECT count(*) FROM information_schema.tables WHERE table_schema = 'public'")"
if [[ "$existing" != "0" ]]; then
  echo "ERROR: ${DB_NAME} already has ${existing} table(s) in public." >&2
  echo "rebuild.sh only creates a schema in an empty database; upgrade existing" >&2
  echo "databases with db/db_scripts/migrations/ instead." >&2
  exit 1
fi

for rel in "${FILES[@]}"; do
  path="$ROOT_DIR/$rel"
  if [[ ! -f "$path" ]]; then
    echo "ERROR: missing DDL file: $rel" >&2
    exit 1
  fi
  echo "→ $rel"
  "${PSQL[@]}" -q -f "$path"
done

echo
echo "Done: ${#FILES[@]} files applied."
