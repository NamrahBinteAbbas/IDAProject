"""
Data Oversampling Layer - IoT sensor stream (file 07)

Makes the sensor readings for a refresh quarter (refresh 1 = Jan-Mar 2026,
2 = Apr-Jun 2026, ... the same periods as the batch files, so the stream and
the batch data describe the same weeks).

How the readings are made
  Zone loggers (24)  : the same quarter one year earlier is repeated one year
                       later on the same 3-hour grid. Temperature moves by
                       +/-0.15 C and humidity by +/-0.5 points (random), the
                       battery is 0.67 points lower (the yearly drain seen in
                       the history). The breach flags and alert severity are
                       recalculated with the logger's own rules, which we
                       measured on the history: breach = outside the logger
                       limits, Critical when 3 C or more outside, else Warning.
  Truck loggers      : every shipment that is on the road during the quarter
                       gets one logger, IOT-TRN-<shipment number>, as in the
                       history. Its trip is copied from a real trip in the
                       history on the same lane (plant -> warehouse) with the
                       same transport mode and the same cold chain need:
                       readings from the dispatch date 00:00 to dispatch +
                       TransitHours, every 30 or 60 minutes like the template,
                       GPS track, temperature (+/-0.3 C), humidity, shocks and
                       door openings taken along the template trip.
                       This includes the 30 shipments dispatched in January
                       2026 that are in the original delivery file but have no
                       readings yet, and the last reading of the 2 trips that
                       were still on the road at midnight on 31 December 2025.
  Reading IDs        : continue after IOTR-0000293425, in event-time order.
  Arrival time       : event time + the template's network delay, so ~1.6% of
                       readings arrive late (5 minutes to 1 hour), like the
                       history.

Two business events are simulated on purpose (like the WH006 capacity change
in the batch generator), because the history has almost only one-reading
excursions and none in transit:
  refresh 1  cooling failure in the monitored zone holding the most stock on
             17 Feb 2026, 4 readings (06:00-15:00 UTC) above the limit
  refresh 2  reefer unit failure on a refrigerated road shipment carrying
             cold chain stock in May 2026, 6 readings (3 hours) above 8 C

Faults, as a real gateway would send them (~0.2% of rows): an empty DeviceID,
an impossible timestamp, a temperature of 999.9 (sensor fault code) or an empty
temperature. And ~0.1% of readings are sent twice (a resend a few minutes
later), which the pipeline must not count twice.

Everything is seeded, so the same refresh always gives the same readings.
"""
import os
from datetime import datetime

import numpy as np
import pandas as pd

from cc_lib import generate_batch

IOT_FILE = "07_iot_streaming_data.csv"
TS_FMT = "%Y-%m-%dT%H:%M:%SZ"
BAD_ROW_SHARE = 0.002
RESEND_SHARE = 0.001
BATTERY_DRAIN_PER_YEAR = 0.67

COLUMNS = ["SensorReadingID", "DeviceID", "DeviceType", "AssetType", "ShipmentID", "SSCC18", "WarehouseID",
           "StorageZoneID", "EventTimestampUTC", "IngestionTimestampUTC", "EventSequenceNumber", "TemperatureC",
           "RelativeHumidityPct", "Latitude", "Longitude", "DoorOpenFlag", "ShockG", "BatteryLevelPct",
           "SignalStrengthDbm", "StorageMinTempC", "StorageMaxTempC", "MaxHumidityPct", "TemperatureBreachFlag",
           "HumidityBreachFlag", "ThresholdBreachFlag", "AlertSeverity", "ReadingQuality", "DataLatencySeconds",
           "LateArrivalFlag", "SourceStream"]
NUMERIC = ["EventSequenceNumber", "TemperatureC", "RelativeHumidityPct", "Latitude", "Longitude", "ShockG",
           "BatteryLevelPct", "SignalStrengthDbm", "StorageMinTempC", "StorageMaxTempC", "MaxHumidityPct",
           "DataLatencySeconds"]

COLD_LIMITS = (2.0, 8.0, 75.0)
AMBIENT_LIMITS = (15.0, 25.0, 65.0)


# ------------------------------------------------------------------ helpers
def read_history(source_dir):
    df = pd.read_csv(os.path.join(source_dir, IOT_FILE), dtype=str, keep_default_na=False)
    for c in NUMERIC:
        df[c] = pd.to_numeric(df[c], errors="coerce")
    df["_event"] = pd.to_datetime(df["EventTimestampUTC"], format=TS_FMT)
    return df


def _apply_logger_rules(df):
    """Breach flags and severity, the way the loggers in the history set them."""
    t, lo, hi = df["TemperatureC"], df["StorageMinTempC"], df["StorageMaxTempC"]
    temp_breach = (t < lo) | (t > hi)
    deviation = np.maximum(t - hi, lo - t)
    hum_breach = df["RelativeHumidityPct"] > df["MaxHumidityPct"]
    shock = df["ShockG"]
    is_truck = df["AssetType"] == "Shipment"
    df["TemperatureBreachFlag"] = np.where(temp_breach, "Y", "N")
    df["HumidityBreachFlag"] = np.where(hum_breach, "Y", "N")
    shock_warn = is_truck & (shock >= 2.5)
    df["ThresholdBreachFlag"] = np.where(temp_breach | hum_breach | shock_warn, "Y", "N")
    severity = np.where(temp_breach & (deviation >= 3), "Critical",
                np.where(temp_breach | hum_breach, "Warning", "Normal"))
    severity = np.where(is_truck & (shock >= 3.5), "Critical",
                np.where(is_truck & (shock >= 2.5) & (severity == "Normal"), "Warning", severity))
    df["AlertSeverity"] = severity
    return df


def _set_arrival(df):
    df["IngestionTimestampUTC"] = (df["_event"] + pd.to_timedelta(df["DataLatencySeconds"], unit="s")).dt.strftime(TS_FMT)
    df["EventTimestampUTC"] = df["_event"].dt.strftime(TS_FMT)
    df["LateArrivalFlag"] = np.where(df["DataLatencySeconds"] > 300, "Y", "N")
    return df


# ---------------------------------------------------------- zone loggers
def zone_readings(history, q_start, q_end, rng):
    zones = history[history["AssetType"] == "WarehouseZone"]
    last_seq = zones.groupby("DeviceID")["EventSequenceNumber"].max()
    hist_end = zones["_event"].max()
    base = zones[(zones["_event"] >= q_start - pd.DateOffset(years=1))
                 & (zones["_event"] < q_end + pd.Timedelta(days=1) - pd.DateOffset(years=1))].copy()
    base["_event"] = base["_event"] + pd.DateOffset(years=1)
    base = base[(base["_event"] >= q_start) & (base["_event"] < q_end + pd.Timedelta(days=1))]
    base = base.sort_values(["DeviceID", "_event"]).reset_index(drop=True)
    n = len(base)
    base["TemperatureC"] = np.round(base["TemperatureC"] + rng.normal(0, 0.15, n), 2)
    base["RelativeHumidityPct"] = np.round(np.clip(base["RelativeHumidityPct"] + rng.normal(0, 0.5, n), 5, 99), 2)
    base["BatteryLevelPct"] = np.round(np.clip(base["BatteryLevelPct"] - BATTERY_DRAIN_PER_YEAR, 0, 100), 1)
    # sequence numbers continue the device's history on the same 3-hour grid
    steps = ((base["_event"] - hist_end) / pd.Timedelta(hours=3)).round().astype(int)
    base["EventSequenceNumber"] = base["DeviceID"].map(last_seq).astype(int) + steps
    return base


# --------------------------------------------------------- truck loggers
def _shipment_table(deliveries, cold_flags):
    d = deliveries.copy()
    d["_line"] = pd.to_numeric(d["ShipmentLineNumber"], errors="coerce")
    d = d.sort_values(["ShipmentID", "_line"])
    first = d.groupby("ShipmentID").first()
    t = pd.DataFrame({
        "dispatch": pd.to_datetime(first["DispatchDate"]),
        "hours": pd.to_numeric(first["TransitHours"]).astype(int),
        "plant": first["OriginPlantID"],
        "warehouse": first["DestinationWarehouseID"],
        "mode": first["TransportMode"],
        "sscc": first["SSCC18"],
    })
    t["cold"] = d.groupby("ShipmentID")["MedicineID"].agg(lambda s: any(cold_flags.get(m, False) for m in s))
    return t


def _templates(history, shipments):
    trucks = history[history["AssetType"] == "Shipment"].sort_values(["ShipmentID", "_event"])
    trips = {sid: g.reset_index(drop=True) for sid, g in trucks.groupby("ShipmentID")}
    known = shipments.loc[shipments.index.intersection(list(trips))]
    return trips, known


def _pick_template(row, sid, trips, known, rng):
    if sid in trips:
        return sid
    for keys in (["plant", "warehouse", "mode", "cold"], ["mode", "cold"], ["cold"]):
        match = known
        for k in keys:
            match = match[match[k] == row[k]]
        if len(match):
            return match.index[rng.integers(len(match))]
    return known.index[0]


def truck_readings(history, shipments, wh_coords, q_start, q_end):
    trips, known = _templates(history, shipments)
    q_stop = q_end + pd.Timedelta(days=1)
    parts = []
    for sid, row in shipments.iterrows():
        trip_end = row["dispatch"] + pd.Timedelta(hours=int(row["hours"]))
        if trip_end < q_start or row["dispatch"] >= q_stop:
            continue
        # one random stream per shipment: the same trip comes out in every refresh
        rng = np.random.default_rng(int(sid[-7:]) + 7000)
        tpl_id = _pick_template(row, sid, trips, known, rng)
        tpl = trips[tpl_id]
        cadence = int(round(tpl["_event"].diff().dt.total_seconds().median() / 60)) if len(tpl) > 1 else 30
        n = int(row["hours"]) * 60 // cadence + 1
        times = row["dispatch"] + pd.to_timedelta(np.arange(n) * cadence, unit="m")
        keep = np.asarray((times >= q_start) & (times < q_stop))
        if not keep.any():
            continue
        m = len(tpl)
        own = tpl_id == sid
        idx = np.arange(n) if own else np.round(np.arange(n) * (m - 1) / max(n - 1, 1)).astype(int)
        idx = np.minimum(idx, m - 1)
        r = tpl.iloc[idx].reset_index(drop=True).copy()
        r["_event"] = times
        cold = bool(row["cold"])
        lo, hi, rh = COLD_LIMITS if cold else AMBIENT_LIMITS
        if not own:
            tpl_lo = tpl["StorageMinTempC"].iloc[0]
            # a template with the other temperature class is moved into this one's range
            shift = 0.0 if tpl_lo == lo else ((lo + hi) / 2 - (tpl["StorageMinTempC"].iloc[0] + tpl["StorageMaxTempC"].iloc[0]) / 2)
            r["TemperatureC"] = np.round(np.clip(r["TemperatureC"] + shift + rng.normal(0, 0.3, n), lo + 0.3, hi - 0.3), 2)
            r["RelativeHumidityPct"] = np.round(np.clip(r["RelativeHumidityPct"] + rng.normal(0, 1.0, n), 10, rh - 1), 2)
            # GPS: the template track, moved so it ends at this warehouse
            end_lat, end_lon = tpl["Latitude"].iloc[-1], tpl["Longitude"].iloc[-1]
            w_lat, w_lon = wh_coords[row["warehouse"]]
            r["Latitude"] = np.round(r["Latitude"] - end_lat + w_lat + rng.normal(0, 0.003, n), 6)
            r["Longitude"] = np.round(r["Longitude"] - end_lon + w_lon + rng.normal(0, 0.003, n), 6)
            r.loc[n - 1, ["Latitude", "Longitude"]] = [w_lat, w_lon]
        elif n > m:
            # the reading the history is missing (trip still on the road at year end)
            w_lat, w_lon = wh_coords[row["warehouse"]]
            r.loc[m:, ["Latitude", "Longitude"]] = [w_lat, w_lon]
        r["DeviceID"] = f"IOT-TRN-{sid[-7:]}"
        r["ShipmentID"] = sid
        r["SSCC18"] = row["sscc"]
        r["EventSequenceNumber"] = np.arange(1, n + 1)
        r["StorageMinTempC"], r["StorageMaxTempC"], r["MaxHumidityPct"] = lo, hi, rh
        parts.append(r[keep])
    return pd.concat(parts, ignore_index=True) if parts else pd.DataFrame(columns=list(history.columns))


# ------------------------------------------------------- business events
def cooling_failure(readings, snapshots, when):
    """Refresh 1: the monitored zone with the most stock on the day loses cooling
    for 9 hours (4 readings), ending in a Critical excursion."""
    day = when.strftime("%Y-%m-%d")
    logged = set(readings.loc[readings["AssetType"] == "WarehouseZone", "StorageZoneID"])
    snap = snapshots[(snapshots["SnapshotDate"] == day) & snapshots["StorageZoneID"].isin(logged)]
    if snap.empty:
        return readings, None
    zone = (snap.assign(q=pd.to_numeric(snap["ClosingQuantityPacks"], errors="coerce"))
            .groupby("StorageZoneID")["q"].sum().idxmax())
    rise = [2.4, 4.1, 3.3, 1.2]
    for k, extra in enumerate(rise):
        t = when + pd.Timedelta(hours=3 * k)
        sel = (readings["StorageZoneID"] == zone) & (readings["_event"] == t)
        readings.loc[sel, "TemperatureC"] = readings.loc[sel, "StorageMaxTempC"] + extra
    return readings, zone


def reefer_failure(readings, shipments, month_start):
    """Refresh 2: the first refrigerated road shipment with cold chain cargo
    dispatched in the month loses its reefer unit 10 hours into the trip."""
    cand = shipments[(shipments["mode"] == "Refrigerated road") & shipments["cold"]
                     & (shipments["dispatch"] >= month_start)
                     & (shipments["dispatch"] < month_start + pd.DateOffset(months=1))
                     & (shipments["hours"] >= 24)].sort_values("dispatch")
    if cand.empty:
        return readings, None
    sid = cand.index[0]
    start = cand.iloc[0]["dispatch"] + pd.Timedelta(hours=10)
    profile = [9.1, 10.4, 11.2, 10.8, 9.6, 8.6]
    trip = readings[(readings["ShipmentID"] == sid) & (readings["_event"] >= start)].sort_values("_event")
    for value, i in zip(profile, trip.index[:len(profile)]):
        readings.loc[i, "TemperatureC"] = value
    return readings, sid


# ---------------------------------------------------------------- faults
def _add_faults(df, rng):
    df = df.copy()
    n_bad = max(1, int(len(df) * BAD_ROW_SHARE))
    idx = rng.choice(df.index, size=n_bad, replace=False)
    for k, i in enumerate(idx):
        problem = k % 4
        if problem == 0:
            df.at[i, "DeviceID"] = ""
        elif problem == 1:
            df.at[i, "EventTimestampUTC"] = "2026-02-30T25:61:00Z"
        elif problem == 2:
            df.at[i, "TemperatureC"] = "999.9"
        else:
            df.at[i, "TemperatureC"] = ""
    n_dup = max(1, int(len(df) * RESEND_SHARE))
    dup = df.loc[rng.choice(df.index, size=n_dup, replace=False)].copy()
    resend = pd.to_datetime(dup["IngestionTimestampUTC"], format=TS_FMT) + \
        pd.to_timedelta(rng.integers(120, 600, n_dup), unit="s")
    dup["IngestionTimestampUTC"] = resend.dt.strftime(TS_FMT)
    return pd.concat([df, dup], ignore_index=True)


# -------------------------------------------------------------------- main
def build(refresh_no, source_dir, batch_parts=None, history=None):
    """All readings of quarters 1..refresh_no (so IDs are the same in every
    refresh), returned for refresh_no only."""
    history = history if history is not None else read_history(source_dir)
    batch_parts = batch_parts or generate_batch.build(refresh_no, source_dir)
    master = pd.read_csv(os.path.join(source_dir, generate_batch.MASTER_FILE), dtype=str, keep_default_na=False)
    cold_flags = {m: f.upper() in ("Y", "YES", "TRUE", "1")
                  for m, f in zip(master["MedicineID"], master["ColdChainFlag"])}
    deliveries = pd.concat([batch_parts["original_deliveries"], batch_parts["all_new_deliveries"]], ignore_index=True)
    shipments = _shipment_table(deliveries, cold_flags)
    zones = history[history["AssetType"] == "WarehouseZone"]
    wh_coords = {w: (g["Latitude"].iloc[0], g["Longitude"].iloc[0]) for w, g in zones.groupby("WarehouseID")}

    frames, events = [], []
    for q in range(1, refresh_no + 1):
        q_start, q_end = generate_batch.period(q)
        rng = np.random.default_rng(8000 + q)
        z = zone_readings(history, q_start, q_end, rng)
        t = truck_readings(history, shipments, wh_coords, q_start, q_end)
        r = pd.concat([z, t], ignore_index=True)
        if q == 1:
            r, zone = cooling_failure(r, batch_parts["warehouse_all"], pd.Timestamp("2026-02-17 06:00"))
            events.append(f"refresh 1: cooling failure in {zone} on 2026-02-17 06:00-15:00 UTC" if zone else
                          "refresh 1: no monitored zone with stock on 2026-02-17, cooling failure skipped")
        if q == 2:
            r, sid = reefer_failure(r, shipments, pd.Timestamp("2026-05-01"))
            events.append(f"refresh 2: reefer failure on {sid} (10 hours after dispatch)" if sid else
                          "refresh 2: no refrigerated cold chain shipment in May 2026, reefer failure skipped")
        r["_q"] = q
        frames.append(r)

    allr = pd.concat(frames, ignore_index=True)
    allr = _apply_logger_rules(allr)
    allr = _set_arrival(allr)
    allr = allr.sort_values(["_event", "DeviceID"], kind="stable").reset_index(drop=True)
    first_id = int(history["SensorReadingID"].str[-10:].astype(int).max()) + 1
    allr["SensorReadingID"] = [f"IOTR-{first_id + i:010d}" for i in range(len(allr))]
    out = allr[allr["_q"] == refresh_no].copy()
    out["Latitude"] = np.where(out["AssetType"] == "Shipment", out["Latitude"].round(6), out["Latitude"].round(4))
    out["Longitude"] = np.where(out["AssetType"] == "Shipment", out["Longitude"].round(6), out["Longitude"].round(4))
    for c in ["EventSequenceNumber", "SignalStrengthDbm", "DataLatencySeconds"]:
        out[c] = out[c].astype(int)
    for c in ["StorageMinTempC", "StorageMaxTempC", "MaxHumidityPct"]:
        out[c] = out[c].map(lambda v: f"{v:g}")
    return out[COLUMNS].reset_index(drop=True), [e for e in events if e.startswith(f"refresh {refresh_no}")]


def run(refresh_no, source_dir, out_dir, batch_parts=None, seed=None):
    start, end = generate_batch.period(refresh_no)
    readings, events = build(refresh_no, source_dir, batch_parts)
    rng = np.random.default_rng(seed if seed is not None else 9000 + refresh_no)
    readings = _add_faults(readings.astype(object), rng)
    # the producer replays the readings in the order they reach the gateway
    order = pd.to_datetime(readings["IngestionTimestampUTC"], format=TS_FMT, errors="coerce")
    readings = readings.assign(_o=order).sort_values("_o", kind="stable").drop(columns="_o")
    os.makedirs(out_dir, exist_ok=True)
    name = f"iot_R{refresh_no}_{datetime.now():%Y%m%d%H%M%S}.csv"
    tmp = os.path.join(out_dir, name + ".tmp")
    readings.to_csv(tmp, index=False)
    os.replace(tmp, os.path.join(out_dir, name))
    for e in events:
        print(f"[generator] simulated event: {e}")
    zones = (readings["AssetType"] == "WarehouseZone").sum()
    print(f"[generator] iot            {len(readings):>7,} rows ({zones:,} zone, {len(readings) - zones:,} truck) -> {name}")
    return [{"refresh_no": refresh_no, "source_name": "iot", "period_start": start.date(),
             "period_end": end.date(), "rows_generated": len(readings), "file_name": name}], events


def split_history(source_dir, out_dir):
    """Refresh 0: the original 07 file as monthly backfill files for the stream pipeline."""
    history = pd.read_csv(os.path.join(source_dir, IOT_FILE), dtype=str, keep_default_na=False)
    month = history["EventTimestampUTC"].str[:7]
    os.makedirs(out_dir, exist_ok=True)
    stats = []
    for m, part in history.groupby(month):
        name = f"iot_backfill_{m.replace('-', '_')}.csv"
        month_end = (pd.Timestamp(f"{m}-01") + pd.offsets.MonthEnd(0)).date()
        tmp = os.path.join(out_dir, name + ".tmp")
        part.to_csv(tmp, index=False)
        os.replace(tmp, os.path.join(out_dir, name))
        stats.append({"refresh_no": 0, "source_name": "iot", "period_start": f"{m}-01",
                      "period_end": month_end, "rows_generated": len(part), "file_name": name})
    print(f"[initial load] split {IOT_FILE} into {len(stats)} monthly backfill files ({len(history):,} rows)")
    return stats
