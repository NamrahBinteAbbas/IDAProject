"""
Analytical Query Layer - Phase 3

The dimensional queries behind each dashboard visual. Every execution is
timed and logged to ops.query_log (query execution time, daily query count
and error rate for the query-layer DE dashboard).

The heavy lifting (minutes out of range, mean kinetic temperature, OTIF per
shipment) is done once at load time in the hourly exposure, excursion and
traceability facts, which is what keeps these queries fast while the sensor
fact grows every minute.
"""
import time

from cc_lib import mart

QUERIES = [
    # (query_id, dashboard, widget, sql)
    ("Q1a", "Excursion heatmaps", "Zone x hour-of-day heatmap (minutes out of range, last 30 days)", """
        SELECT ZoneLabel, HourLabel, sum(MinutesOutOfRange) AS minutes_out, max(abs(MaxTempDeviationC)) AS worst_dev_c
        FROM vw_bi_zone_heatmap_hourly
        WHERE HourStartUTC > (SELECT now_utc FROM vw_sensor_now) - INTERVAL 30 DAY
        GROUP BY ALL ORDER BY 1, 2"""),
    ("Q1b", "Excursion heatmaps", "Zone x month heatmap (% of time out of range, full history)", """
        SELECT ZoneLabel, YearMonth,
               round(100.0 * sum(MinutesOutOfRange) / nullif(sum(MinutesMonitored), 0), 3) AS pct_time_out,
               round(10000 / -ln(sum(MKTSumExp) / sum(MinutesMonitored)) - 273.15, 2) AS mkt_c
        FROM vw_bi_zone_heatmap_hourly GROUP BY ALL ORDER BY 1, 2"""),
    ("Q1c", "Excursion heatmaps", "Live status of every logger", """
        SELECT AssetType, CurrentStatus, ConnectionStatus, count(*) AS loggers, sum(ValueOnBoardUSD) AS value_usd
        FROM vw_bi_live_device_status GROUP BY ALL ORDER BY 1, 2"""),
    ("Q1d", "Excursion heatmaps", "Live heatmap, last 48 hours of sensor time", """
        SELECT AssetLabel, HourStartUTC, MaxTempC, MinutesOutOfRange, ExposureStatus
        FROM vw_bi_live_heatmap ORDER BY AssetLabel, HourStartUTC"""),
    ("Q1e", "Excursion heatmaps", "In-transit heatmap: carrier x hour of trip", """
        SELECT CarrierName, least(HourOfTrip, 168) AS hour_of_trip, round(avg(AvgTempC), 2) AS avg_temp_c,
               max(MaxShockG) AS max_shock_g, sum(MinutesOutOfRange) AS minutes_out
        FROM vw_bi_transit_heatmap_hourly GROUP BY ALL ORDER BY 1, 2"""),
    ("Q1f", "Excursion heatmaps", "Excursions by severity, type and location", """
        SELECT Location, ExcursionType, Severity, count(*) AS excursions,
               round(sum(DurationHours), 1) AS hours, sum(ValueAtRiskUSD) AS value_at_risk_usd
        FROM vw_bi_excursion_events GROUP BY ALL ORDER BY 1, 2, min(SeveritySort) DESC"""),
    ("Q2a", "Carrier OTIF & freight", "OTIF and cost per pack by carrier (all time)", """
        SELECT CarrierName, TransportMode, sum(Shipments) AS shipments,
               round(100.0 * sum(OTIFShipments) / sum(Shipments), 2) AS otif_pct,
               round(sum(FreightCostUSD) / sum(ShippedPacks), 4) AS cost_per_pack,
               round(1000.0 * sum(FreightCostUSD) / sum(PackMiles), 4) AS cost_per_1000_pack_miles
        FROM vw_bi_carrier_otif_monthly GROUP BY ALL ORDER BY otif_pct DESC"""),
    ("Q2b", "Carrier OTIF & freight", "OTIF trend by carrier and month", """
        SELECT DispatchMonth, CarrierName, OTIFPct, OnTimePct, InFullPct, FreightCostPerPackUSD
        FROM vw_bi_carrier_otif_monthly ORDER BY 1, 2"""),
    ("Q2c", "Carrier OTIF & freight", "Lane x carrier scorecard", """
        SELECT Lane, CarrierName, Shipments, OTIFPct, FreightCostPerPackUSD, FreightCostPerMileUSD,
               AvgTransitMKTC, ShockEvents
        FROM vw_bi_lane_performance ORDER BY Lane, FreightCostPerPackUSD"""),
    ("Q2d", "Carrier OTIF & freight", "Shock events per 100 monitored shipments by carrier", """
        SELECT CarrierName, sum(ShockEvents) AS shock_events, sum(MonitoredShipments) AS monitored,
               round(100.0 * sum(ShockEvents) / nullif(sum(MonitoredShipments), 0), 2) AS per_100_shipments
        FROM vw_bi_carrier_otif_monthly GROUP BY 1 ORDER BY 4 DESC"""),
    ("Q3a", "Traceability", "Lot cold chain status and value under review", """
        SELECT ColdChainStatus, count(*) AS lots, sum(CurrentOnHandPacks) AS packs_on_hand,
               sum(ValueUnderReviewUSD) AS value_under_review_usd
        FROM vw_bi_lot_traceability GROUP BY 1 ORDER BY 2 DESC"""),
    ("Q3b", "Traceability", "Trace one batch from plant to zone", """
        SELECT ProductionBatchID, PlantName, ShipmentID, CarrierName, DispatchDate, DeliveryDate,
               WarehouseName, StorageZoneID, TransitMKTC, StorageMKTC, ColdChainStatus
        FROM vw_bi_lot_traceability
        WHERE ProductionBatchID = (SELECT max(ProductionBatchID) FROM vw_bi_lot_traceability)"""),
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
                print(f"[query] {qid:4s} {ms:9.2f} ms {rows:>7,} rows {status:7s} {dashboard} / {widget}")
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
