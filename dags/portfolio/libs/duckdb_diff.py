"""
DuckDB diff engine (v2 – business-key based).

Compares current fact_offers vs previous offers_snapshot using a stable
business key instead of offer_id. This eliminates false churn caused by
scrapers regenerating offer_id across runs.

Business key: (bank_id, restaurant_id, card_type_id, location_id, valid_days_norm)
"""
import os
from datetime import datetime, timezone

import duckdb


DEFAULT_DUCKDB_PATH = "/opt/airflow/dags/datitos_nam.duckdb"

# SQL expression that builds a deterministic business key from row columns.
# valid_days is normalized: trimmed, uppercased, days sorted alphabetically.
BK_EXPR = """
    COALESCE(bank_id,'') || '|' ||
    COALESCE(restaurant_id,'') || '|' ||
    COALESCE(card_type_id,'') || '|' ||
    COALESCE(location_id,'') || '|' ||
    COALESCE(
        list_sort(
            str_split(UPPER(TRIM(COALESCE(valid_days,''))), ',')
        )::VARCHAR,
    '')
"""

# Same expression usable with table aliases
def _bk(alias: str) -> str:
    """Return the business-key SQL expression prefixed with a table alias."""
    return BK_EXPR.replace("bank_id", f"{alias}.bank_id") \
                  .replace("restaurant_id", f"{alias}.restaurant_id") \
                  .replace("card_type_id", f"{alias}.card_type_id") \
                  .replace("location_id", f"{alias}.location_id") \
                  .replace("valid_days", f"{alias}.valid_days")


def compute_duckdb_diff(
    diff_date: str,
    run_id: str,
    db_path: str | None = None,
) -> dict:
    """
    Compute diff between current fact_offers and previous snapshot.

    Uses a stable business key for matching instead of offer_id.
    Classifications:
      - added:    business_key in current but NOT in previous snapshot
      - removed:  business_key in previous snapshot but NOT in current
      - changed:  same business_key, different discount_pct/discount_cap/valid_days
      - id_churn: same business_key + same attrs, but different offer_id
    """
    db_path = db_path or os.environ.get("PF_DUCKDB_PATH", DEFAULT_DUCKDB_PATH)
    con = duckdb.connect(db_path)
    try:
        # Find previous snapshot date
        prev = con.execute("""
            SELECT MAX(snapshot_date) FROM offers_snapshot
            WHERE snapshot_date <= CAST(? AS DATE)
        """, [diff_date]).fetchone()[0]

        current_count = con.execute("SELECT count(*) FROM fact_offers").fetchone()[0]

        # Guardrail: empty current → skip diff to avoid false mass-removals
        if current_count == 0:
            print(f"⚠️ fact_offers is empty for {diff_date} — skipping diff")
            return {
                "diff_date": diff_date,
                "run_id": run_id,
                "prev_snapshot_date": None,
                "generated_at": datetime.now(timezone.utc).isoformat(),
                "counts": {
                    "added": 0, "removed": 0, "changed": 0,
                    "id_churn": 0,
                    "current_total": 0,
                    "previous_total": 0,
                },
                "status": "empty_current",
            }

        if prev is None:
            print(f"💡 No previous snapshot found before {diff_date} — first run fallback")
            return {
                "diff_date": diff_date,
                "run_id": run_id,
                "prev_snapshot_date": None,
                "generated_at": datetime.now(timezone.utc).isoformat(),
                "counts": {
                    "added": 0, "removed": 0, "changed": 0,
                    "id_churn": 0,
                    "current_total": current_count,
                    "previous_total": 0,
                },
                "status": "no_previous_snapshot",
            }

        prev_str = str(prev)
        prev_count = con.execute("""
            SELECT count(*) FROM offers_snapshot WHERE snapshot_date = CAST(? AS DATE)
        """, [prev_str]).fetchone()[0]

        print(f"📊 Diff: current fact_offers ({current_count}) vs snapshot {prev_str} ({prev_count})")

        # Clear previous diff for this date (idempotent reruns)
        con.execute(
            "DELETE FROM diff_offers WHERE diff_date = CAST(? AS DATE)",
            [diff_date],
        )

        bk_f = _bk("f")
        bk_s = _bk("s")

        # ── ADDED: business_key in current but NOT in previous snapshot ──
        con.execute(f"""
            INSERT INTO diff_offers
                (diff_date, run_id, diff_type, offer_id,
                 restaurant_id, bank_id, card_type_id, location_id,
                 valid_days, discount_pct, discount_cap,
                 business_key, churn_type)
            SELECT
                CAST(? AS DATE), ?, 'added', f.offer_id,
                f.restaurant_id, f.bank_id, f.card_type_id, f.location_id,
                f.valid_days, f.discount_pct, f.discount_cap,
                {bk_f}, 'none'
            FROM fact_offers f
            WHERE ({bk_f}) NOT IN (
                SELECT {bk_s}
                FROM offers_snapshot s
                WHERE s.snapshot_date = CAST(? AS DATE)
            )
        """, [diff_date, run_id, prev_str])

        added = con.execute("""
            SELECT count(*) FROM diff_offers
            WHERE diff_date = CAST(? AS DATE) AND run_id = ? AND diff_type = 'added'
        """, [diff_date, run_id]).fetchone()[0]

        # ── REMOVED: business_key in snapshot but NOT in current ──
        con.execute(f"""
            INSERT INTO diff_offers
                (diff_date, run_id, diff_type, offer_id,
                 restaurant_id, bank_id, card_type_id, location_id,
                 valid_days, discount_pct, discount_cap,
                 business_key, churn_type)
            SELECT
                CAST(? AS DATE), ?, 'removed', s.offer_id,
                s.restaurant_id, s.bank_id, s.card_type_id, s.location_id,
                s.valid_days, s.discount_pct, s.discount_cap,
                {bk_s}, 'none'
            FROM offers_snapshot s
            WHERE s.snapshot_date = CAST(? AS DATE)
              AND ({bk_s}) NOT IN (
                SELECT {bk_f} FROM fact_offers f
              )
        """, [diff_date, run_id, prev_str])

        removed = con.execute("""
            SELECT count(*) FROM diff_offers
            WHERE diff_date = CAST(? AS DATE) AND run_id = ? AND diff_type = 'removed'
        """, [diff_date, run_id]).fetchone()[0]

        # ── CHANGED: same business_key, different discount attrs ──
        con.execute(f"""
            INSERT INTO diff_offers
                (diff_date, run_id, diff_type, offer_id,
                 restaurant_id, bank_id, card_type_id, location_id,
                 valid_days, discount_pct, discount_cap,
                 prev_valid_days, prev_discount_pct, prev_discount_cap,
                 business_key, churn_type)
            SELECT DISTINCT ON (f.offer_id)
                CAST(? AS DATE), ?, 'changed', f.offer_id,
                f.restaurant_id, f.bank_id, f.card_type_id, f.location_id,
                f.valid_days, f.discount_pct, f.discount_cap,
                s.valid_days, s.discount_pct, s.discount_cap,
                {bk_f}, 'none'
            FROM fact_offers f
            JOIN offers_snapshot s
              ON ({bk_f}) = ({bk_s}) AND s.snapshot_date = CAST(? AS DATE)
            WHERE f.discount_pct IS DISTINCT FROM s.discount_pct
               OR f.discount_cap IS DISTINCT FROM s.discount_cap
               OR UPPER(TRIM(COALESCE(f.valid_days,'')))
                  IS DISTINCT FROM UPPER(TRIM(COALESCE(s.valid_days,'')))
            ORDER BY f.offer_id
        """, [diff_date, run_id, prev_str])

        changed = con.execute("""
            SELECT count(*) FROM diff_offers
            WHERE diff_date = CAST(? AS DATE) AND run_id = ? AND diff_type = 'changed'
        """, [diff_date, run_id]).fetchone()[0]

        # ── ID_CHURN: same business_key + same attrs, different offer_id ──
        con.execute(f"""
            INSERT INTO diff_offers
                (diff_date, run_id, diff_type, offer_id,
                 restaurant_id, bank_id, card_type_id, location_id,
                 valid_days, discount_pct, discount_cap,
                 business_key, churn_type)
            SELECT DISTINCT ON (f.offer_id)
                CAST(? AS DATE), ?, 'id_churn', f.offer_id,
                f.restaurant_id, f.bank_id, f.card_type_id, f.location_id,
                f.valid_days, f.discount_pct, f.discount_cap,
                {bk_f}, 'id_churn'
            FROM fact_offers f
            JOIN offers_snapshot s
              ON ({bk_f}) = ({bk_s}) AND s.snapshot_date = CAST(? AS DATE)
            WHERE f.offer_id != s.offer_id
              AND f.discount_pct IS NOT DISTINCT FROM s.discount_pct
              AND f.discount_cap IS NOT DISTINCT FROM s.discount_cap
              AND UPPER(TRIM(COALESCE(f.valid_days,'')))
                  IS NOT DISTINCT FROM UPPER(TRIM(COALESCE(s.valid_days,'')))
            ORDER BY f.offer_id
        """, [diff_date, run_id, prev_str])

        id_churn = con.execute("""
            SELECT count(*) FROM diff_offers
            WHERE diff_date = CAST(? AS DATE) AND run_id = ? AND diff_type = 'id_churn'
        """, [diff_date, run_id]).fetchone()[0]
        
        # ── POST-PROCESSING: Collapse pure card_type_id changes into 'changed' ──
        con.execute("""
            INSERT INTO diff_offers (
                diff_date, run_id, diff_type, offer_id,
                restaurant_id, bank_id, card_type_id, location_id,
                valid_days, discount_pct, discount_cap,
                prev_card_type_id, business_key, churn_type
            )
            SELECT DISTINCT ON (a.offer_id)
                a.diff_date, a.run_id, 'changed', a.offer_id,
                a.restaurant_id, a.bank_id, a.card_type_id, a.location_id,
                a.valid_days, a.discount_pct, a.discount_cap,
                r.card_type_id AS prev_card_type_id,
                a.business_key,
                'card_type_migration'
            FROM diff_offers a
            JOIN diff_offers r ON a.diff_date = r.diff_date
                               AND a.run_id = r.run_id
                               AND a.restaurant_id = r.restaurant_id
                               AND a.bank_id = r.bank_id
                               AND a.location_id = r.location_id
                               AND a.discount_pct IS NOT DISTINCT FROM r.discount_pct
                               AND UPPER(TRIM(COALESCE(a.valid_days,''))) = UPPER(TRIM(COALESCE(r.valid_days,'')))
            WHERE a.diff_type = 'added'
              AND r.diff_type = 'removed'
              AND a.diff_date = CAST(? AS DATE)
              AND a.run_id = ?
            ORDER BY a.offer_id
        """, [diff_date, run_id])

        # Delete the paired components
        con.execute("""
            DELETE FROM diff_offers
            WHERE diff_date = CAST(? AS DATE)
              AND run_id = ?
              AND diff_type IN ('added', 'removed')
              AND (
                  offer_id IN (
                      SELECT a.offer_id
                      FROM diff_offers a
                      JOIN diff_offers r ON a.diff_date = r.diff_date
                                         AND a.run_id = r.run_id
                                         AND a.restaurant_id = r.restaurant_id
                                         AND a.bank_id = r.bank_id
                                         AND a.location_id = r.location_id
                                         AND a.discount_pct IS NOT DISTINCT FROM r.discount_pct
                                         AND UPPER(TRIM(COALESCE(a.valid_days,''))) = UPPER(TRIM(COALESCE(r.valid_days,'')))
                      WHERE a.diff_type = 'added' AND r.diff_type = 'removed'
                        AND a.diff_date = CAST(? AS DATE)
                        AND a.run_id = ?
                  )
                  OR offer_id IN (
                      SELECT r.offer_id
                      FROM diff_offers a
                      JOIN diff_offers r ON a.diff_date = r.diff_date
                                         AND a.run_id = r.run_id
                                         AND a.restaurant_id = r.restaurant_id
                                         AND a.bank_id = r.bank_id
                                         AND a.location_id = r.location_id
                                         AND a.discount_pct IS NOT DISTINCT FROM r.discount_pct
                                         AND UPPER(TRIM(COALESCE(a.valid_days,''))) = UPPER(TRIM(COALESCE(r.valid_days,'')))
                      WHERE a.diff_type = 'added' AND r.diff_type = 'removed'
                        AND a.diff_date = CAST(? AS DATE)
                        AND a.run_id = ?
                  )
              )
        """, [diff_date, run_id, diff_date, run_id, diff_date, run_id])

        # Recalculate totals
        added = con.execute("SELECT count(*) FROM diff_offers WHERE diff_date = CAST(? AS DATE) AND run_id = ? AND diff_type = 'added'", [diff_date, run_id]).fetchone()[0]
        removed = con.execute("SELECT count(*) FROM diff_offers WHERE diff_date = CAST(? AS DATE) AND run_id = ? AND diff_type = 'removed'", [diff_date, run_id]).fetchone()[0]
        changed = con.execute("SELECT count(*) FROM diff_offers WHERE diff_date = CAST(? AS DATE) AND run_id = ? AND diff_type = 'changed'", [diff_date, run_id]).fetchone()[0]

        # ── Anomaly guardrail ──
        if prev_count > 0 and (added + removed) > 0.3 * prev_count:
            print(
                f"⚠️ ANOMALY: added({added})+removed({removed}) = {added+removed} "
                f"exceeds 30% of previous_total({prev_count}). "
                f"Review for data quality issues."
            )

        summary = {
            "diff_date": diff_date,
            "run_id": run_id,
            "prev_snapshot_date": prev_str,
            "generated_at": datetime.now(timezone.utc).isoformat(),
            "counts": {
                "added": added,
                "removed": removed,
                "changed": changed,
                "id_churn": id_churn,
                "current_total": current_count,
                "previous_total": prev_count,
            },
            "status": "ok",
        }

        print(f"📊 Diff result: +{added} / -{removed} / ~{changed} / 🔄{id_churn} id_churn")
        return summary

    finally:
        con.close()
