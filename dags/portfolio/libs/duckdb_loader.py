"""
DuckDB loader for portfolio.
Builds a local DuckDB file from SQL schema + transformers using JSON inputs.
"""
import json
import os
import shutil
import duckdb


def _read_sql(path: str, json_base_path: str) -> str:
    with open(path, 'r', encoding='utf-8') as f:
        sql = f.read()
    return sql.replace('{{JSON_BASE_PATH}}', json_base_path)


def _cleanup_duckdb_files(path: str) -> None:
    for candidate in (path, f"{path}.wal", f"{path}.tmp"):
        if os.path.exists(candidate):
            try:
                os.remove(candidate)
            except OSError:
                pass


def _execute_build_on_connection(
    con: duckdb.DuckDBPyConnection,
    sql_dir: str,
    json_base_path: str,
    snapshot_date: str | None,
    run_id: str | None,
    use_transaction: bool,
) -> None:
    # 1. Schema + ref data
    schema_sql = _read_sql(os.path.join(sql_dir, 'schema_v2.sql'), json_base_path)
    con.execute(schema_sql)

    ref_sql = _read_sql(os.path.join(sql_dir, 'ref_locations.sql'), json_base_path)
    con.execute(ref_sql)

    # 2. Snapshot current fact_offers BEFORE rebuild
    if snapshot_date and run_id:
        row_count = con.execute("SELECT count(*) FROM fact_offers").fetchone()[0]
        if row_count > 0:
            # Rerun replaces: delete existing snapshot for this date
            con.execute(
                "DELETE FROM offers_snapshot WHERE snapshot_date = CAST(? AS DATE)",
                [snapshot_date],
            )
            con.execute("""
                INSERT INTO offers_snapshot
                    (snapshot_date, run_id, offer_id, restaurant_id, bank_id,
                     card_type_id, location_id, valid_days, discount_pct, discount_cap, online,
                     d_lunes, d_martes, d_miercoles, d_jueves, d_viernes, d_sabado, d_domingo)
                SELECT
                    CAST(? AS DATE), ?,
                    offer_id, restaurant_id, bank_id, card_type_id,
                    location_id, valid_days, discount_pct, discount_cap, online,
                    d_lunes, d_martes, d_miercoles, d_jueves, d_viernes, d_sabado, d_domingo
                FROM fact_offers
            """, [snapshot_date, run_id])
            print(f"📸 Snapshot: {row_count} offers saved for {snapshot_date}")
        else:
            print(f"📸 Snapshot: fact_offers empty, nothing to snapshot for {snapshot_date}")

    # 2b & 3. Clear fact_offers and run modular transformers.
    # For file-backed DBs, atomicity is provided by staging DB copy + os.replace
    # so transformers can auto-commit per file (avoiding DuckDB ART PK collisions
    # on TEMP TABLE + DELETE + INSERT patterns in zz_02_overrides.sql).
    transformers_dir = os.path.join(sql_dir, 'transformers')
    errors = []

    if use_transaction:
        con.execute("BEGIN TRANSACTION")
    try:
        con.execute("DELETE FROM fact_offers")

        for sql_file in sorted(os.listdir(transformers_dir)):
            if not sql_file.endswith('.sql'):
                continue

            # Skip if the corresponding JSON is explicitly an empty list
            bank_name = sql_file.replace('.sql', '')
            json_file = os.path.join(json_base_path, f"{bank_name}.json")
            if os.path.exists(json_file):
                try:
                    with open(json_file, 'r', encoding='utf-8') as f:
                        data = json.load(f)
                    if not data:
                        print(f"⏩ Skipping {sql_file} because {bank_name}.json is empty (scraper failed/no data).")
                        continue
                except Exception:
                    pass

            sql = _read_sql(os.path.join(transformers_dir, sql_file), json_base_path)
            try:
                con.execute(sql)
            except Exception as e:
                errors.append(f"{sql_file}: {e}")
                if use_transaction:
                    break

        if errors:
            if use_transaction:
                con.execute("ROLLBACK")
            raise RuntimeError('Transformer failures: ' + ' | '.join(errors))

        if use_transaction:
            con.execute("COMMIT")
    except Exception:
        if use_transaction:
            try:
                con.execute("ROLLBACK")
            except Exception:
                pass
        raise


def build_duckdb(
    db_path: str,
    sql_dir: str,
    json_base_path: str,
    snapshot_date: str | None = None,
    run_id: str | None = None,
) -> None:
    """
    Build DuckDB using schema_v2.sql + ref_locations.sql + transformers/*.sql.

    If snapshot_date is provided, snapshots current fact_offers into
    offers_snapshot BEFORE running the transformers (persistent, for diff).
    For file-backed DBs, builds into a staging copy and swaps via os.replace
    so a transformer failure never leaves the live DB empty or partial.
    Raises RuntimeError if any transformer fails.
    """
    json_base_path = json_base_path.replace('\\', '/')
    if db_path == ':memory:':
        con = duckdb.connect(db_path)
        try:
            _execute_build_on_connection(
                con, sql_dir, json_base_path, snapshot_date, run_id, use_transaction=True
            )
        finally:
            con.close()
        return

    db_dir = os.path.dirname(db_path)
    if db_dir:
        os.makedirs(db_dir, exist_ok=True)

    staging_path = f"{db_path}.staging_{os.getpid()}.duckdb"
    _cleanup_duckdb_files(staging_path)

    try:
        if os.path.exists(db_path):
            shutil.copy2(db_path, staging_path)
            wal_path = f"{db_path}.wal"
            if os.path.exists(wal_path):
                shutil.copy2(wal_path, f"{staging_path}.wal")

        con = duckdb.connect(staging_path)
        try:
            _execute_build_on_connection(
                con, sql_dir, json_base_path, snapshot_date, run_id, use_transaction=False
            )
        finally:
            con.close()

        os.replace(staging_path, db_path)
        # Clean up any stale WAL on target after atomic replacement with a cleanly closed DB
        stale_wal = f"{db_path}.wal"
        if os.path.exists(stale_wal):
            try:
                os.remove(stale_wal)
            except OSError:
                pass
    except Exception:
        _cleanup_duckdb_files(staging_path)
        raise
    finally:
        # Ensure no leftover staging sidecar files remain
        for sidecar in (f"{staging_path}.wal", f"{staging_path}.tmp"):
            if os.path.exists(sidecar):
                try:
                    os.remove(sidecar)
                except OSError:
                    pass

