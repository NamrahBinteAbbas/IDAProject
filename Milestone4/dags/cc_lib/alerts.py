"""
Excursion alerts.

After every stream load, every Major or Critical excursion in the mart is
synchronised into Postgres ops.excursion_alerts (one row per excursion):

  * a new excursion        -> a new alert, also appended as one JSON line to
                              data/alerts/alerts_YYYY-MM-DD.jsonl (what a
                              paging / e-mail service would pick up)
  * an excursion that grew -> the same alert is updated (escalated) and
                              written to the JSON file again
  * an excursion that disappeared because a late reading merged it into
    another one           -> status 'Superseded'

Status: 'Active' while the device is still outside its limits, 'Ended -
review' once it is back inside, 'Historical' for excursions that came from
the history backfill (no live emission time).
alert_latency_sec = when the alert was raised minus when the first reading
of the excursion left the gateway (end-to-end detection time).
"""
import json
import os
from datetime import datetime, timezone

from cc_lib import mart

ALERT_DIR = os.path.join(mart.DATA_DIR, "alerts")

COLS = ["excursion_id", "device_id", "asset_type", "asset_id", "warehouse_id", "excursion_type", "severity",
        "action_required", "started_at", "ended_at", "peak_value", "allowed_range", "packs_at_risk",
        "value_at_risk_usd", "first_emitted_at", "status"]


def _current_excursions():
    con = mart.connect()
    try:
        min_sev = con.execute("SELECT value FROM ref_cold_chain_policy WHERE parameter = 'alert_min_severity'").fetchone()[0]
        rows = con.execute("""
            SELECT e.ExcursionID, dv.DeviceID, dv.AssetType,
                   CASE WHEN dv.AssetType = 'WarehouseZone' THEN z.StorageZoneID ELSE s.ShipmentID END,
                   CASE WHEN e.WarehouseKey <> -1 THEN w.WarehouseID END,
                   e.ExcursionType, e.Severity, e.ActionRequired, e.StartUTC, e.EndUTC,
                   e.PeakValue,
                   CASE WHEN e.ExcursionType = 'Shock' THEN '< ' || CAST(e.AllowedMax AS VARCHAR) || ' g'
                        WHEN e.ExcursionType = 'Humidity' THEN '<= ' || CAST(e.AllowedMax AS VARCHAR) || ' %RH'
                        ELSE CAST(e.AllowedMin AS VARCHAR) || ' to ' || CAST(e.AllowedMax AS VARCHAR) || ' C' END,
                   e.PacksAtRisk, e.ValueAtRiskUSD, e.FirstEmittedAtUTC,
                   CASE WHEN e.FirstEmittedAtUTC IS NULL THEN 'Historical'
                        WHEN e.IsOngoing THEN 'Active' ELSE 'Ended - review' END
            FROM Fact_Excursion_Event e
            JOIN DimDevice dv ON dv.DeviceKey = e.DeviceKey
            JOIN DimStorageZone z ON z.StorageZoneKey = e.StorageZoneKey
            JOIN DimShipment s ON s.ShipmentKey = e.ShipmentKey
            JOIN DimWarehouse w ON w.WarehouseKey = e.WarehouseKey
            WHERE e.SeveritySort >= ?""", [min_sev]).fetchall()
    finally:
        con.close()
    return {r[0]: dict(zip(COLS, r)) for r in rows}


def _json_value(v):
    if isinstance(v, datetime):
        return v.replace(tzinfo=timezone.utc).isoformat()
    if v is None or isinstance(v, (int, str, bool)):
        return v
    return float(v)


def sync_alerts(pg_conn):
    current = _current_excursions()
    with pg_conn.cursor() as cur:
        cur.execute("SET TIME ZONE 'UTC'")
        cur.execute("""SELECT excursion_id, severity, ended_at, status, peak_value
                       FROM ops.excursion_alerts WHERE status <> 'Superseded'""")
        known = {r[0]: r[1:] for r in cur.fetchall()}

    new, changed = [], []
    for eid, a in current.items():
        if eid not in known:
            new.append(a)
            continue
        sev, ended, status, peak = known[eid]
        if (sev, status) != (a["severity"], a["status"]) or ended.replace(tzinfo=None) != a["ended_at"] \
                or float(peak) != float(a["peak_value"]):
            changed.append(a)
    gone = [eid for eid in known if eid not in current]

    with pg_conn.cursor() as cur:
        for a in new + changed:
            values = [a[c] for c in COLS]
            cur.execute(f"""
                INSERT INTO ops.excursion_alerts ({', '.join(COLS)}, alert_latency_sec)
                VALUES ({', '.join(['%s'] * len(COLS))},
                        extract(epoch FROM clock_timestamp() - %s::timestamp AT TIME ZONE 'UTC'))
                ON CONFLICT (excursion_id) DO UPDATE SET
                    severity = EXCLUDED.severity, action_required = EXCLUDED.action_required,
                    ended_at = EXCLUDED.ended_at, peak_value = EXCLUDED.peak_value,
                    packs_at_risk = EXCLUDED.packs_at_risk, value_at_risk_usd = EXCLUDED.value_at_risk_usd,
                    status = EXCLUDED.status, updated_at = clock_timestamp()""",
                        values + [a["first_emitted_at"]])
        if gone:
            cur.execute("UPDATE ops.excursion_alerts SET status = 'Superseded', updated_at = clock_timestamp() "
                        "WHERE excursion_id = ANY(%s)", (gone,))
    pg_conn.commit()

    live = [a for a in new + changed if a["status"] != "Historical"]
    if live:
        os.makedirs(ALERT_DIR, exist_ok=True)
        path = os.path.join(ALERT_DIR, f"alerts_{datetime.now(timezone.utc):%Y-%m-%d}.jsonl")
        with open(path, "a", encoding="utf-8") as f:
            for a in live:
                event = "NEW" if a in new else "UPDATED"
                f.write(json.dumps({"event": event, **{k: _json_value(v) for k, v in a.items()}}) + "\n")
        for a in live:
            print(f"[alert] {'NEW' if a in new else 'UPDATE':6s} {a['severity']:8s} {a['excursion_type']:16s} "
                  f"{a['asset_id']} peak={a['peak_value']} allowed {a['allowed_range']} -> {a['action_required']}")
    print(f"[alert] new={len(new)} updated={len(changed)} superseded={len(gone)} "
          f"(live: {len(live)}, historical: {len(new) + len(changed) - len(live)})")
    return {"new": len(new), "updated": len(changed), "superseded": len(gone), "live": len(live)}
