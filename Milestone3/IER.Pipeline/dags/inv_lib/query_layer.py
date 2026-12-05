"""
Analytical Query Layer - Phase 2

The dimensional queries behind each dashboard visual. Every execution is
timed and logged to ops.query_log (query execution time, daily query count
and error rate for the query-layer DE dashboard).

The queries read the pre-aggregated tables and BI views, which is what keeps
them well under a second as the snapshot fact grows.
"""
import time

from inv_lib import mart

QUERIES = [
    # (query_id, dashboard, widget, sql)
    ("Q1a", "Stockout vs overstock", "Status count by region (latest day)", """
        SELECT Region, StockStatus, count(*) AS skus, sum(UsablePacks) AS usable_packs,
               sum(ExcessCostValueUSD) AS excess_value_usd
        FROM vw_bi_stock_position_latest
        WHERE StockStatus <> 'In quarantine'
        GROUP BY ALL ORDER BY Region, min(StockStatusSort)"""),
    ("Q1b", "Stockout vs overstock", "Medicines below reorder point (latest day)", """
        SELECT WarehouseName, MedName, StockStatus, UsablePacks, AvgDailyDemandPacks, DaysOfCover,
               ReorderPointPacks, ShortfallPacks, ProjectedStockoutDate
        FROM vw_bi_stock_position_latest
        WHERE StockStatusSort <= 3
        ORDER BY StockStatusSort, DaysOfCover NULLS FIRST"""),
    ("Q1c", "Stockout vs overstock", "Daily stockout and overstock trend", """
        SELECT SnapshotDate, sum(StockoutSKUs) AS stockouts, sum(OverstockSKUs) AS overstock,
               sum(ActiveSKUs) AS active_skus, sum(ExcessCostValueUSD) AS excess_value_usd
        FROM vw_bi_stock_status_daily GROUP BY 1 ORDER BY 1"""),
    ("Q1d", "Stockout vs overstock", "Capacity utilisation by warehouse (latest day)", """
        SELECT WarehouseName, OnHandPacks, CapacityPacks, CapacityUtilisationPct
        FROM vw_bi_stock_status_daily WHERE IsLatestSnapshot ORDER BY CapacityUtilisationPct DESC"""),
    ("Q2a", "Near-expiry risk", "Expiry matrix: class x 30/60/90 days", """
        SELECT TherapeuticClass, ExpiryBucket, sum(UsablePacks) AS packs,
               sum(InventoryCostValueUSD) AS at_risk_value_usd
        FROM vw_bi_expiry_risk_lots
        WHERE IsFinancialAtRisk
        GROUP BY ALL ORDER BY at_risk_value_usd DESC"""),
    ("Q2b", "Near-expiry risk", "Projected write-off by warehouse", """
        SELECT WarehouseName, sum(InventoryCostValueUSD) FILTER (WHERE IsFinancialAtRisk) AS at_risk_value_usd,
               sum(ProjectedWriteOffValueUSD) AS projected_write_off_usd
        FROM vw_bi_expiry_risk_lots GROUP BY 1 ORDER BY 3 DESC"""),
    ("Q2c", "Near-expiry risk", "At-risk value at each month end", """
        SELECT YearMonth, ExpiryBucket, sum(InventoryCostValueUSD) AS value_usd
        FROM vw_bi_expiry_risk_monthly
        WHERE ExpiryBucketSort BETWEEN 0 AND 3
        GROUP BY ALL ORDER BY 1, 2"""),
    ("Q3a", "FEFO compliance", "FEFO score per warehouse (all time)", """
        SELECT WarehouseName, sum(PickLines) AS pick_lines,
               round(100.0 * sum(CompliantPickLines) / sum(PickLines), 2) AS fefo_pct
        FROM vw_bi_fefo_compliance_monthly GROUP BY 1 ORDER BY 3"""),
    ("Q3b", "FEFO compliance", "FEFO score per warehouse by month", """
        SELECT YearMonth, WarehouseName, FEFOCompliancePct, NonCompliantPickLines
        FROM vw_bi_fefo_compliance_monthly ORDER BY 1, 2"""),
    ("Q4a", "Replenishment", "Inbound OTIF and lead time by warehouse", """
        SELECT WarehouseName, sum(ShipmentLines) AS lines, round(100.0 * sum(OTIFLines) / sum(ShipmentLines), 2) AS otif_pct,
               round(sum(AvgReleaseToReceiptDays * ShipmentLines) / sum(ShipmentLines), 2) AS release_to_receipt_days
        FROM vw_bi_replenishment_monthly GROUP BY 1 ORDER BY 1"""),
]


def run_all(pg_conn=None, batch_id=None, verbose=True):
    con = mart.connect()
    results = []
    try:
        for qid, dashboard, widget, sql in QUERIES:
            t0 = time.perf_counter()
            status, error, rows = "SUCCESS", None, 0
            try:
                rows = len(con.execute(sql).fetchall())
            except Exception as e:  # noqa: BLE001 - failures are part of the metric
                status, error = "FAILED", str(e)[:2000]
            ms = round((time.perf_counter() - t0) * 1000, 3)
            results.append((batch_id, qid, dashboard, widget, ms, rows, status, error))
            if verbose:
                print(f"[query] {qid:4s} {ms:9.2f} ms {rows:>6,} rows {status:7s} {dashboard} / {widget}")
    finally:
        con.close()

    if pg_conn is not None:
        with pg_conn.cursor() as cur:
            cur.executemany(
                """INSERT INTO ops.query_log (batch_id, query_id, dashboard, widget, duration_ms,
                                              rows_returned, status, error_message)
                   VALUES (%s,%s,%s,%s,%s,%s,%s,%s)""", results)
        pg_conn.commit()
    return results
