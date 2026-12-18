# `db/` — schema and SQL scripts

Decided 2026-09-20 and built 2026-12-15 (board item *Reconcile DB schema - init migrations and
scripts*). Reconciliation is **manual and written down**: there's no migration framework or
`schema_migrations` table.

## Layout

| Path | What it is | When it runs |
|---|---|---|
| `init.sql` | Fresh-create part 1: `stocks`, `price_bars` (+ `price_hourly` view), `dividends`, `fundamentals`, `stock_tags`, `fetch_log`, the `updated_at` trigger, `v_active_tags`, `v_latest_fundamentals` | New database only |
| `create/watchlists.sql` | Fresh-create part 2: `watchlist_members`, `v_watchlists` | New database only |
| `create/portfolio.sql` | Fresh-create part 3: `transaction`, `trade`, `transfer`, `position`, `cash_transaction`, `opening_lot` | New database only |
| `rebuild.sh` | Applies the three files above, in order, to an **empty** database (refuses otherwise) | New database only |
| `init_legacy.sql` | The pre-reconcile `init.sql`, archived. Not a working create path | Never |
| `db_scripts/migrations/` | The upgrade trail for existing databases. Every schema change ever applied to prod, including the original `add_positions.sql`, `add_watchlists.sql` and `extend_dividents.sql` | Once per existing database |
| `db_scripts/seeds/` | Data scripts: watchlist seeds (`core`, `benchmarks`, `holdings`, dev), stock tags, `retire_tech_from_core` | By hand, as needed |
| `db_scripts/exports/` | Read-only exports and audits (`*_export.sql`, `missing_fundamentals.sql`) | By hand, as needed |
| `db_scripts/backups/` | Old `pg_dump` snapshots | Never (restore only) |
| `scripts/` | Analysis queries and views (`returns_*.sql`) | By hand, as needed |

## Making a new database

```bash
createdb -h <host> -U postgres -O stock_user stocks_new
DB_NAME=stocks_new ./db/rebuild.sh
```

Then seed watchlists from `db_scripts/seeds/` if you need them. The bundle reproduces prod's schema
exactly, including column order: on 2026-12-15 a `pg_dump --schema-only` diff of a fresh build
against `rosmerta__prod` matched once `migrations/align_with_create_bundle.sql` was applied to the
copy of prod.

## Changing the schema

1. Write a migration in `db_scripts/migrations/`. Make it idempotent where possible (`IF NOT
   EXISTS`, guarded `DO` blocks) and add a header saying what it does and how to run it.
2. **In the same commit**, change the fresh-create bundle (`init.sql` or `create/*.sql`) so a new
   database ends up identical. Add new columns at the **end** of the table definition, which is
   where `ALTER TABLE ... ADD COLUMN` puts them on an existing database.
3. If a view uses `f.*` or similar, re-create it in the migration: Postgres expands `*` when the
   view is created, so a view doesn't pick up columns added later.
4. Check it: build a throwaway database with `rebuild.sh`, and compare its
   `pg_dump --schema-only --no-owner --no-privileges` with prod's.

**Golden rule:** never edit a migration that has already been applied to a database you can't
recreate. Fix forward with a new migration.

Data-only changes (dedupes, watchlist edits) are migrations too if they must run once on every
existing database (e.g. `dedupe_stocks_symbol_exchange.sql`). Otherwise they go in `seeds/`.
