"""
Data Ingestion Layer - Phase 3

Two ways in, both ending in the Postgres staging area (the ODS):

  * Batch files 01-04 (load_file): read a CSV from data/incoming, check every
    row, load the good rows, keep the bad rows with a reason, and write one
    monitoring row per file to ops.batch_load_log. Same loader as Phase 2.

  * IoT stream 07 (load_stream_file): small micro-batch files from
    data/stream/incoming, one every minute. Same checks-then-COPY idea, plus
    the streaming metrics: throughput (readings per second), end-to-end latency
    (database commit time minus the time the gateway emitted the reading) and
    the number of malformed readings. One row per micro-batch goes to
    ops.stream_batch_log.

New rows are always ADDED; a row whose key is already in staging is skipped
and counted as a duplicate, so loading the same file twice does no harm.
"""
import io
import time
from dataclasses import dataclass
from datetime import datetime, timezone

import pandas as pd


@dataclass
class Source:
    name: str
    file_prefix: str
    table: str
    key_cols: list
    record_id_col: str


SOURCES = {
    "master": Source("master", "01_master_data", "staging.stg_master",
                     ["MedicineID", "EffectiveFromDate"], "MedicineID"),
    "manufacturing": Source("manufacturing", "02_manufacturing_data", "staging.stg_manufacturing",
                            ["ManufacturingOrderID"], "ManufacturingOrderID"),
    "delivery": Source("delivery", "03_manufacturer_delivery_data", "staging.stg_mfr_delivery",
                       ["ShipmentID", "ShipmentLineNumber"], "ShipmentID"),
    "warehouse": Source("warehouse", "04_warehouse_data", "staging.stg_warehouse",
                        ["InventorySnapshotID", "SnapshotDate"], "InventorySnapshotID"),
    "iot": Source("iot", "07_iot_streaming_data", "staging.stg_iot",
                  ["SensorReadingID", "EventTimestampUTC"], "SensorReadingID"),
}

IOT_TS_FORMAT = "%Y-%m-%dT%H:%M:%SZ"

WAREHOUSE_QTY_COLS = [
    "OpeningQuantityPacks", "ReceivedQuantityPacks", "PutawayQuantityPacks", "QuarantineQuantityPacks",
    "AvailableQuantityPacks", "ReservedQuantityPacks", "PickedQuantityPacks", "ShippedQuantityPacks",
    "TransferInQuantityPacks", "TransferOutQuantityPacks", "DamagedQuantityPacks",
    "ExpiredQuantityPacks", "ClosingQuantityPacks",
]


# ------------------------------------------------------------ validation
def _empty(series):
    return series.isna() | (series.astype(str).str.strip() == "")


def _bad_date(series):
    return pd.to_datetime(series, format="%Y-%m-%d", errors="coerce").isna()


def _num(series):
    return pd.to_numeric(series, errors="coerce")


def _not_positive(series):
    n = _num(series)
    return n.isna() | (n <= 0)


def _negative(series):
    n = _num(series)
    return n.isna() | (n < 0)


def _bad_ts(series):
    return pd.to_datetime(series, format=IOT_TS_FORMAT, errors="coerce", utc=True).isna()


def _outside(series, low, high):
    n = _num(series)
    return n.isna() | (n < low) | (n > high)


def _iot_checks(df):
    """Rules for one sensor reading. Ranges are what a logger can physically
    report; whether the reading breaks the medicine's storage limits is a
    business question answered later in the mart, not a reason to drop it."""
    asset = df["AssetType"].fillna("").str.strip()
    checks = [
        (_empty(df["SensorReadingID"]), "SensorReadingID is empty"),
        (_empty(df["DeviceID"]), "DeviceID is empty"),
        (_bad_ts(df["EventTimestampUTC"]), "Invalid EventTimestampUTC"),
        (~asset.isin(["WarehouseZone", "Shipment"]), "AssetType is not WarehouseZone or Shipment"),
        ((asset == "Shipment") & _empty(df["ShipmentID"]), "Shipment reading without ShipmentID"),
        ((asset == "WarehouseZone") & (_empty(df["WarehouseID"]) | _empty(df["StorageZoneID"])),
         "Zone reading without WarehouseID or StorageZoneID"),
        (_outside(df["TemperatureC"], -40, 70), "TemperatureC missing or outside the sensor range (-40 to 70 C)"),
        (_outside(df["RelativeHumidityPct"], 0, 100), "RelativeHumidityPct missing or not between 0 and 100"),
        (_outside(df["Latitude"], -90, 90) | _outside(df["Longitude"], -180, 180), "Invalid GPS position"),
        (_outside(df["ShockG"], 0, 50), "ShockG missing or outside 0-50 g"),
        (_outside(df["BatteryLevelPct"], 0, 100), "BatteryLevelPct not between 0 and 100"),
    ]
    return checks


def _checks(source_name, df):
    """List of (mask_of_bad_rows, reason). The first failing rule is reported."""
    if source_name == "iot":
        return _iot_checks(df)
    checks = [(_empty(df["MedicineID"]), "MedicineID is empty")]

    if source_name == "master":
        checks.append((_bad_date(df["EffectiveFromDate"]), "Invalid EffectiveFromDate"))
        for c in ["UnitManufacturingCostUSD", "WholesalePriceUSD", "RecommendedRetailPriceUSD"]:
            checks.append((_not_positive(df[c]), f"{c} is not > 0"))

    elif source_name == "manufacturing":
        checks.append((_empty(df["ManufacturingOrderID"]), "ManufacturingOrderID is empty"))
        checks.append((_empty(df["ProductionBatchID"]), "ProductionBatchID is empty"))
        for c in ["OrderDate", "ActualCompletionDate", "BatchReleaseDate", "ExpiryDate"]:
            checks.append((_bad_date(df[c]), f"Invalid {c}"))
        for c in ["ActualQuantityPacks", "RejectedQuantityPacks", "ReleasedQuantityPacks"]:
            checks.append((_negative(df[c]), f"{c} is negative"))
        expiry = pd.to_datetime(df["ExpiryDate"], errors="coerce")
        done = pd.to_datetime(df["ActualCompletionDate"], errors="coerce")
        checks.append((expiry <= done, "ExpiryDate is not after ActualCompletionDate"))
        # rules from the Transform.OLTP sheet of our Milestone 1 workbook
        checks.append((_not_positive(df["StandardBatchSizePacks"]), "StandardBatchSizePacks is not > 0"))
        checks.append((_num(df["ReleasedQuantityPacks"]) + _num(df["RejectedQuantityPacks"])
                       > _num(df["ActualQuantityPacks"]),
                       "Released + Rejected is more than ActualQuantityPacks"))
        yield_pct = _num(df["YieldPct"])
        checks.append((yield_pct.isna() | (yield_pct < 0) | (yield_pct > 100), "YieldPct is not between 0 and 100"))
        for c in ["SetupHours", "RunHours", "DowntimeHours", "DelayDays",
                  "LaborCostUSD", "MaterialCostUSD", "OverheadCostUSD", "TotalManufacturingCostUSD"]:
            checks.append((_negative(df[c]), f"{c} is negative"))
        parts = _num(df["LaborCostUSD"]) + _num(df["MaterialCostUSD"]) + _num(df["OverheadCostUSD"])
        checks.append(((parts - _num(df["TotalManufacturingCostUSD"])).abs() > 0.01,
                       "Labor + Material + Overhead does not add up to TotalManufacturingCostUSD"))

    elif source_name == "delivery":
        checks.append((_empty(df["ShipmentID"]), "ShipmentID is empty"))
        checks.append((_not_positive(df["ShipmentLineNumber"]), "ShipmentLineNumber is not > 0"))
        checks.append((_empty(df["DestinationWarehouseID"]), "DestinationWarehouseID is empty"))
        for c in ["DispatchDate", "ActualDeliveryDate"]:
            checks.append((_bad_date(df[c]), f"Invalid {c}"))
        checks.append((_not_positive(df["ShippedQuantityPacks"]), "ShippedQuantityPacks is not > 0"))
        checks.append((_negative(df["ReceivedQuantityPacks"]), "ReceivedQuantityPacks is negative"))
        checks.append((_num(df["ReceivedQuantityPacks"]) > _num(df["ShippedQuantityPacks"]),
                       "ReceivedQuantityPacks is more than ShippedQuantityPacks"))
        delivered = pd.to_datetime(df["ActualDeliveryDate"], errors="coerce")
        dispatched = pd.to_datetime(df["DispatchDate"], errors="coerce")
        checks.append((delivered < dispatched, "ActualDeliveryDate is before DispatchDate"))
        for c in ["DamagedQuantityPacks", "ShortQuantityPacks", "FreightCostUSD", "FreightCostPerPackUSD"]:
            checks.append((_negative(df[c]), f"{c} is negative"))
        for c in ["DistanceMiles", "TransitHours"]:
            checks.append((_not_positive(df[c]), f"{c} is not > 0"))

    elif source_name == "warehouse":
        checks.append((_empty(df["InventorySnapshotID"]), "InventorySnapshotID is empty"))
        checks.append((_empty(df["WarehouseLotID"]), "WarehouseLotID is empty"))
        checks.append((_empty(df["WarehouseID"]), "WarehouseID is empty"))
        for c in ["SnapshotDate", "BatchExpiryDate"]:
            checks.append((_bad_date(df[c]), f"Invalid {c}"))
        for c in WAREHOUSE_QTY_COLS:
            checks.append((_negative(df[c]), f"{c} is negative"))
        # stock must balance: what came in minus what went out = closing stock
        balance = (_num(df["OpeningQuantityPacks"]) + _num(df["ReceivedQuantityPacks"])
                   - _num(df["ShippedQuantityPacks"]) + _num(df["TransferInQuantityPacks"])
                   - _num(df["TransferOutQuantityPacks"]) - _num(df["DamagedQuantityPacks"])
                   - _num(df["ExpiredQuantityPacks"]) + _num(df["AdjustmentQuantityPacks"]))
        checks.append((balance != _num(df["ClosingQuantityPacks"]), "Stock does not balance to ClosingQuantityPacks"))
        checks.append((_not_positive(df["WarehouseTotalCapacityPacks"]), "WarehouseTotalCapacityPacks is not > 0"))
        accuracy = _num(df["OrderPickingAccuracyPct"])
        checks.append(((accuracy < 0) | (accuracy > 100), "OrderPickingAccuracyPct is not between 0 and 100"))
    return checks


def validate(source_name, df):
    """Return (good_rows, rejected) where rejected has record_id + reason."""
    reason = pd.Series([None] * len(df), index=df.index, dtype=object)
    for mask, text in _checks(source_name, df):
        reason = reason.where(~(mask.fillna(False) & reason.isna()), text)
    bad = reason.notna()
    rejected = pd.DataFrame({
        "record_id": df.loc[bad, SOURCES[source_name].record_id_col].astype(str),
        "reason": reason[bad],
    })
    return df.loc[~bad].copy(), rejected


# ------------------------------------------------------------- loading
def _quote(columns):
    return ", ".join(f'"{c}"' if c[0].isupper() else c for c in columns)


def _copy_df(cur, df, table, columns):
    buf = io.StringIO()
    df.to_csv(buf, index=False, header=False, columns=columns)
    buf.seek(0)
    cur.copy_expert(f"COPY {table} ({_quote(columns)}) FROM STDIN WITH (FORMAT csv, NULL '')", buf)


def load_file(conn, source_name, file_path, batch_id):
    """Load one file. Returns a dict with the monitoring numbers."""
    src = SOURCES[source_name]
    file_name = file_path.replace("\\", "/").split("/")[-1]
    started = datetime.now(timezone.utc)
    t0 = time.perf_counter()
    stats = dict(batch_id=batch_id, source_name=source_name, file_name=file_name,
                 started_at=started, rows_read=0, rows_loaded=0, rows_rejected=0,
                 rows_duplicate=0, status="FAILED", error_message=None)
    try:
        df = pd.read_csv(file_path, dtype=str, keep_default_na=False, na_values=[""])
        stats["rows_read"] = len(df)

        good, rejected = validate(source_name, df)
        good = good.drop_duplicates(subset=src.key_cols)
        good["batch_id"] = batch_id
        good["source_file"] = file_name
        columns = list(good.columns)

        with conn.cursor() as cur:
            tmp = f"tmp_{source_name}"
            cur.execute(f"CREATE TEMP TABLE {tmp} (LIKE {src.table} INCLUDING DEFAULTS) ON COMMIT DROP")
            _copy_df(cur, good, tmp, columns)
            cur.execute(f"INSERT INTO {src.table} ({_quote(columns)}) SELECT {_quote(columns)} "
                        f"FROM {tmp} ON CONFLICT DO NOTHING")
            stats["rows_loaded"] = cur.rowcount
            stats["rows_duplicate"] = len(good) - cur.rowcount
            if len(rejected):
                rejected = rejected.assign(batch_id=batch_id, source_name=source_name)
                _copy_df(cur, rejected, "ops.rejected_rows", ["batch_id", "source_name", "record_id", "reason"])
            stats["rows_rejected"] = len(rejected)
        conn.commit()
        stats["status"] = "SUCCESS"
    except Exception as e:  # noqa: BLE001 - every failure is logged
        conn.rollback()
        stats["error_message"] = str(e)[:2000]
        raise
    finally:
        stats["ended_at"] = datetime.now(timezone.utc)
        stats["duration_sec"] = round(time.perf_counter() - t0, 3)
        _write_log(conn, stats)
        print(f"[ingest] {source_name:14s} {file_name}: read={stats['rows_read']:,} "
              f"loaded={stats['rows_loaded']:,} rejected={stats['rows_rejected']:,} "
              f"duplicate={stats['rows_duplicate']:,} {stats['duration_sec']}s {stats['status']}")
    return stats


# ------------------------------------------------------- stream loading
STREAM_LOG_COLS = ["batch_id", "file_name", "started_at", "ended_at", "duration_sec", "rows_received",
                   "rows_loaded", "rows_malformed", "rows_duplicate", "rows_late", "first_event_at",
                   "last_event_at", "first_emitted_at", "throughput_eps", "latency_avg_sec",
                   "latency_max_sec", "is_backfill", "status", "error_message"]


def load_stream_file(conn, file_path, batch_id, is_backfill=False):
    """Load one IoT micro-batch file into staging.stg_iot and log the
    streaming metrics for it. Returns the monitoring numbers as a dict."""
    src = SOURCES["iot"]
    file_name = file_path.replace("\\", "/").split("/")[-1]
    started = datetime.now(timezone.utc)
    t0 = time.perf_counter()
    stats = dict(batch_id=batch_id, file_name=file_name, started_at=started, rows_received=0,
                 rows_loaded=0, rows_malformed=0, rows_duplicate=0, rows_late=0, first_event_at=None,
                 last_event_at=None, first_emitted_at=None, throughput_eps=None, latency_avg_sec=None,
                 latency_max_sec=None, is_backfill=is_backfill, status="FAILED", error_message=None)
    try:
        df = pd.read_csv(file_path, dtype=str, keep_default_na=False, na_values=[""])
        stats["rows_received"] = len(df)
        good, rejected = validate("iot", df)
        before = len(good)
        good = good.drop_duplicates(subset=["SensorReadingID"])
        in_file_dupes = before - len(good)
        if "EmittedAtUTC" in good.columns:
            good = good.rename(columns={"EmittedAtUTC": "emitted_at"})
        good["batch_id"] = batch_id
        good["source_file"] = file_name
        columns = list(good.columns)

        with conn.cursor() as cur:
            cur.execute(f"CREATE TEMP TABLE tmp_iot (LIKE {src.table} INCLUDING DEFAULTS) ON COMMIT DROP")
            _copy_df(cur, good, "tmp_iot", columns)
            # RETURNING gives the commit-side timestamps of exactly the rows that went in
            cur.execute(f"""INSERT INTO {src.table} ({_quote(columns)}) SELECT {_quote(columns)} FROM tmp_iot
                            ON CONFLICT DO NOTHING
                            RETURNING extract(epoch FROM loaded_at - emitted_at),
                                      "EventTimestampUTC", "LateArrivalFlag", emitted_at""")
            inserted = cur.fetchall()
            if len(rejected):
                rejected = rejected.assign(batch_id=batch_id, source_name="iot")
                _copy_df(cur, rejected, "ops.rejected_rows", ["batch_id", "source_name", "record_id", "reason"])
        conn.commit()

        stats["rows_loaded"] = len(inserted)
        stats["rows_duplicate"] = len(good) - len(inserted) + in_file_dupes
        stats["rows_malformed"] = len(rejected)
        if inserted:
            lat = [float(r[0]) for r in inserted if r[0] is not None]
            stats["rows_late"] = sum(1 for r in inserted if r[2] == "Y")
            stats["first_event_at"] = min(r[1] for r in inserted)
            stats["last_event_at"] = max(r[1] for r in inserted)
            emitted = [r[3] for r in inserted if r[3] is not None]
            stats["first_emitted_at"] = min(emitted) if emitted else None
            if lat:
                stats["latency_avg_sec"] = round(sum(lat) / len(lat), 3)
                stats["latency_max_sec"] = round(max(lat), 3)
        stats["status"] = "SUCCESS"
    except Exception as e:  # noqa: BLE001 - every failure is logged
        conn.rollback()
        stats["error_message"] = str(e)[:2000]
        raise
    finally:
        stats["ended_at"] = datetime.now(timezone.utc)
        stats["duration_sec"] = round(time.perf_counter() - t0, 3)
        if stats["rows_loaded"] and stats["duration_sec"]:
            stats["throughput_eps"] = round(stats["rows_loaded"] / stats["duration_sec"], 2)
        with conn.cursor() as cur:
            cur.execute(f"INSERT INTO ops.stream_batch_log ({', '.join(STREAM_LOG_COLS)}) "
                        f"VALUES ({', '.join(['%s'] * len(STREAM_LOG_COLS))})",
                        [stats[c] for c in STREAM_LOG_COLS])
        conn.commit()
        print(f"[stream] {file_name}: received={stats['rows_received']:,} loaded={stats['rows_loaded']:,} "
              f"malformed={stats['rows_malformed']:,} duplicate={stats['rows_duplicate']:,} "
              f"{stats['duration_sec']}s {stats['throughput_eps'] or 0:,.0f} readings/s "
              f"latency avg={stats['latency_avg_sec']}s {stats['status']}")
    return stats


def _write_log(conn, s):
    with conn.cursor() as cur:
        cur.execute(
            """INSERT INTO ops.batch_load_log (batch_id, source_name, file_name, started_at,
                   ended_at, duration_sec, rows_read, rows_loaded, rows_rejected,
                   rows_duplicate, status, error_message)
               VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)""",
            (s["batch_id"], s["source_name"], s["file_name"], s["started_at"],
             s["ended_at"], s["duration_sec"], s["rows_read"], s["rows_loaded"],
             s["rows_rejected"], s["rows_duplicate"], s["status"], s["error_message"]),
        )
    conn.commit()
