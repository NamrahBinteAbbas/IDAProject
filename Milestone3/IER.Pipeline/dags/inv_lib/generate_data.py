"""
Data Oversampling Layer - Phase 2 (Inventory, Expiry & Replenishment)

Makes NEW rows for the three Phase 2 source files so the inventory mart can be
refreshed with a new time period. New data is ADDED to the old data.

Refresh periods are the same as Phase 1, so both marts line up in time:
    refresh 1 = Jan-Mar 2026, 2 = Apr-Jun 2026, 3 = Jul-Sep 2026, 4 = Oct-Dec 2026

How each file is made
  02 manufacturing : the batches ordered in the same quarter one year earlier
                     are repeated one year later (keeps the seasonal production
                     plan). Quantities move by +/-10% and the cost columns are
                     recalculated so Total = Labor + Material + Overhead and
                     CostPerReleasedPack = Total / Released still hold.
  03 delivery      : every new batch is shipped to the same warehouses, with the
                     same carriers and split, as the batch it was copied from.
                     Received = Shipped - Short - Damaged still holds.
  04 warehouse     : NOT copied. The stock that was in each warehouse on the last
                     day of the previous period is carried forward and simulated
                     day by day:
                       * new lots arrive on the delivery date, sit in quarantine
                         for 1-3 days, then become available
                       * daily demand per warehouse + medicine comes from the
                         same month last year (+/-15%), and is picked
                         First-Expired-First-Out, with the occasional non-FEFO
                         pick at each warehouse's historical rate
                       * lots that run out are marked Depleted, lots that reach
                         their expiry date are written off as Expired
                     So stockouts, overstock and near-expiry stock appear
                     naturally instead of being copied.

  A record is published in the refresh in which it is complete: manufacturing
  when the batch record is created, delivery on the actual delivery date,
  warehouse on the snapshot date. A batch ordered in late March therefore shows
  up in the April-June refresh, as it would in a real source extract.

  One business event is simulated to exercise the Type 2 warehouse dimension:
  the New England Cold Chain Hub (WH006) is expanded from 280,000 to 340,000
  packs of capacity from 1 April 2026.

  About 0.2% of the generated rows are broken on purpose (empty MedicineID,
  invalid date, negative quantity) so the validation step has something to catch.

Everything is seeded, so running the same refresh twice gives the same files.

Usage:
    python generate_data.py --refresh 1 --source-dir data/source --out-dir data/incoming
"""
import argparse
import os
from collections import defaultdict
from datetime import datetime

import numpy as np
import pandas as pd

MASTER_FILE = "01_master_data.csv"
MFG_FILE = "02_manufacturing_data.csv"
DELIVERY_FILE = "03_manufacturer_delivery_data.csv"
WAREHOUSE_FILE = "04_warehouse_data.csv"

MAX_REFRESH = 4
BAD_ROW_SHARE = 0.002
FIRST_PERIOD_START = pd.Timestamp("2026-01-01")

# simulated business event (see docstring)
CAPACITY_CHANGES = {"WH006": (pd.Timestamp("2026-04-01"), 340000)}

MFG_DATE_COLS = ["OrderDate", "PlannedStartDate", "PlannedCompletionDate", "ActualStartDate",
                 "ActualCompletionDate", "QualitySampleDate", "BatchReleaseDate", "ExpiryDate"]
DELIVERY_DATE_COLS = ["DispatchDate", "PromisedDeliveryDate", "ActualDeliveryDate"]


def period(refresh_no):
    if not 1 <= refresh_no <= MAX_REFRESH:
        raise ValueError(f"refresh must be between 1 and {MAX_REFRESH}")
    start = FIRST_PERIOD_START + pd.DateOffset(months=3 * (refresh_no - 1))
    end = start + pd.DateOffset(months=3) - pd.Timedelta(days=1)
    return start, end


def _fmt(ts):
    return ts.strftime("%Y-%m-%d")


def _sscc_check_digit(body17):
    total = sum(int(d) * (3 if i % 2 == 0 else 1) for i, d in enumerate(reversed(body17)))
    return str((10 - total % 10) % 10)


class IdCounters:
    """Continues every ID sequence from where the original data stops."""

    def __init__(self, mfg, delivery, warehouse):
        self.order_seq = defaultdict(int)
        for oid in mfg["ManufacturingOrderID"]:
            _, year, seq = oid.split("-")
            self.order_seq[int(year)] = max(self.order_seq[int(year)], int(seq))
        self.batch_seq = mfg["ProductionBatchID"].str[-6:].astype(int).max()
        self.shipment_seq = delivery["ShipmentID"].str[-7:].astype(int).max()
        self.sscc_serial = delivery["SSCC18"].str[8:17].astype(int).max()
        self.seal_seq = delivery["SealNumber"].str[-8:].astype(int).max()
        self.lot_seq = warehouse["WarehouseLotID"].str[-7:].astype(int).max()
        self.snapshot_seq = warehouse["InventorySnapshotID"].str[-9:].astype(int).max()

    def order_id(self, year):
        self.order_seq[year] += 1
        return f"MO-{year}-{self.order_seq[year]:05d}"

    def batch_id(self, year, plant):
        self.batch_seq += 1
        return f"B{year % 100:02d}-{plant}-{self.batch_seq:06d}"

    def shipment_id(self):
        self.shipment_seq += 1
        return f"MFG-SHP-{self.shipment_seq:07d}"

    def sscc(self):
        self.sscc_serial += 1
        body = f"09506001{self.sscc_serial:09d}"
        return body + _sscc_check_digit(body)

    def seal(self):
        self.seal_seq += 1
        return f"SEAL-{self.seal_seq:08d}"

    def lot_id(self):
        self.lot_seq += 1
        return f"WHLOT-{self.lot_seq:07d}"

    def snapshot_id(self):
        self.snapshot_seq += 1
        return f"INV-{self.snapshot_seq:09d}"


# ------------------------------------------------------------ manufacturing
def generate_manufacturing(mfg, quarter_no, ids, rng):
    start, end = period(quarter_no)
    order_dates = pd.to_datetime(mfg["OrderDate"])
    base = mfg[(order_dates >= start - pd.DateOffset(years=1))
               & (order_dates <= end - pd.DateOffset(years=1))]
    base = base.sort_values(["OrderDate", "ManufacturingOrderID"]).reset_index(drop=True)
    new = base.copy()

    for col in MFG_DATE_COLS:
        new[col] = (pd.to_datetime(new[col]) + pd.DateOffset(years=1)).dt.strftime("%Y-%m-%d")
    new["RecordCreatedTimestampUTC"] = (
        pd.to_datetime(new["RecordCreatedTimestampUTC"]) + pd.DateOffset(years=1)
    ).dt.strftime("%Y-%m-%dT%H:%M:%SZ")

    factor = rng.uniform(0.9, 1.1, len(new))
    actual = np.round(base["ActualQuantityPacks"].astype(float) * factor).astype(int)
    rejected = np.minimum(np.round(base["RejectedQuantityPacks"].astype(float) * factor).astype(int), actual)
    is_released = (base["BatchStatus"] == "Released").to_numpy()
    released = np.where(is_released, actual - rejected, 0)
    new["ActualQuantityPacks"] = actual
    new["RejectedQuantityPacks"] = np.where(is_released, rejected, actual)
    new["ReleasedQuantityPacks"] = released
    new["YieldPct"] = np.round(np.where(is_released, released / actual * 100, 0), 2)

    labor = np.round(base["LaborCostUSD"].astype(float) * rng.uniform(0.95, 1.05, len(new)), 2)
    material = np.round(base["MaterialCostUSD"].astype(float) * factor, 2)
    overhead = np.round(base["OverheadCostUSD"].astype(float) * rng.uniform(0.95, 1.05, len(new)), 2)
    total = np.round(labor + material + overhead, 2)
    new["LaborCostUSD"] = labor
    new["MaterialCostUSD"] = material
    new["OverheadCostUSD"] = overhead
    new["TotalManufacturingCostUSD"] = total
    new["CostPerReleasedPackUSD"] = [f"{t / r:.4f}" if r > 0 else "" for t, r in zip(total, released)]

    id_map = {}
    for i, row in new.iterrows():
        year = int(row["OrderDate"][:4])
        new.at[i, "ManufacturingOrderID"] = ids.order_id(year)
        new.at[i, "ProductionBatchID"] = ids.batch_id(year, row["PlantID"])
        id_map[base.at[i, "ProductionBatchID"]] = (new.at[i, "ManufacturingOrderID"],
                                                   new.at[i, "ProductionBatchID"])
    new["SourceSystem"] = "MES_QMS_SIMULATED"
    return new, id_map


# ----------------------------------------------------------------- delivery
def generate_delivery(delivery, new_mfg, id_map, ids, rng):
    released = dict(zip(new_mfg["ProductionBatchID"], new_mfg["ReleasedQuantityPacks"].astype(int)))
    base = delivery[delivery["ProductionBatchID"].isin(id_map)].copy()
    base = base.sort_values(["ShipmentID", "ShipmentLineNumber"]).reset_index(drop=True)

    # spread each new batch's released packs over the same lines as the old batch
    base_total = base.groupby("ProductionBatchID")["ShippedQuantityPacks"].transform(
        lambda s: s.astype(int).sum())
    shipped = []
    remaining = {}
    for i, row in base.iterrows():
        old_batch = row["ProductionBatchID"]
        new_batch = id_map[old_batch][1]
        remaining.setdefault(new_batch, released[new_batch])
        share = int(row["ShippedQuantityPacks"]) / base_total[i]
        qty = min(int(round(released[new_batch] * share)), remaining[new_batch])
        shipped.append(qty)
        remaining[new_batch] -= qty
    base["_shipped"] = shipped
    # give any rounding leftover to the batch's last line
    last_line = base.groupby("ProductionBatchID").tail(1).index
    for i in last_line:
        new_batch = id_map[base.at[i, "ProductionBatchID"]][1]
        base.at[i, "_shipped"] += remaining[new_batch]
    base = base[base["_shipped"] > 0].reset_index(drop=True)

    new = base.drop(columns="_shipped").copy()
    for col in DELIVERY_DATE_COLS:
        new[col] = (pd.to_datetime(new[col]) + pd.DateOffset(years=1)).dt.strftime("%Y-%m-%d")

    shipped = base["_shipped"].astype(int).to_numpy()
    damaged = np.minimum(base["DamagedQuantityPacks"].astype(int).to_numpy(), shipped)
    short = np.minimum(base["ShortQuantityPacks"].astype(int).to_numpy(), shipped - damaged)
    new["ShippedQuantityPacks"] = shipped
    new["DamagedQuantityPacks"] = damaged
    new["ShortQuantityPacks"] = short
    new["ReceivedQuantityPacks"] = shipped - short - damaged

    old_shipped = base["ShippedQuantityPacks"].astype(float).to_numpy()
    freight = np.round(base["FreightCostUSD"].astype(float).to_numpy()
                       * (shipped / old_shipped) ** 0.5 * rng.uniform(0.97, 1.05, len(new)), 2)
    new["FreightCostUSD"] = freight
    new["FreightCostPerPackUSD"] = np.round(freight / shipped, 4)

    shipment_map, seal_map = {}, {}
    for i, row in new.iterrows():
        old_shp = row["ShipmentID"]
        if old_shp not in shipment_map:
            shipment_map[old_shp] = ids.shipment_id()
            seal_map[old_shp] = ids.seal()
        new.at[i, "ShipmentID"] = shipment_map[old_shp]
        new.at[i, "SealNumber"] = seal_map[old_shp]
        new.at[i, "SSCC18"] = ids.sscc()
        mo, batch = id_map[row["ProductionBatchID"]]
        new.at[i, "ManufacturingOrderID"] = mo
        new.at[i, "ProductionBatchID"] = batch
    new["SourceSystem"] = "TMS_EPCIS_SIMULATED"
    return new


# ---------------------------------------------------------------- warehouse
class WarehouseSimulator:
    """Carries lot-level stock forward one day at a time."""

    def __init__(self, master, warehouse, mfg_all, delivery_all, rng):
        self.rng = rng
        self.columns = list(warehouse.columns)
        w = warehouse.copy()
        w["SnapshotDate"] = pd.to_datetime(w["SnapshotDate"])
        for c in ["ClosingQuantityPacks", "ShippedQuantityPacks", "AvailableQuantityPacks"]:
            w[c] = w[c].astype(int)
        self.last_date = w["SnapshotDate"].max()

        self.cold_chain = set(master.loc[master["ColdChainFlag"] == "Y", "MedicineID"])
        self.expiry = dict(zip(mfg_all["ProductionBatchID"], pd.to_datetime(mfg_all["ExpiryDate"])))

        wh_info = w.sort_values("SnapshotDate").groupby("WarehouseID").tail(1)
        self.warehouses = {r.WarehouseID: {"gln": r.WarehouseGLN, "name": r.WarehouseName,
                                           "capacity": int(r.WarehouseTotalCapacityPacks)}
                           for r in wh_info.itertuples()}
        self.zones = defaultdict(list)
        for (wh, zone, cond) in w[["WarehouseID", "StorageZoneID", "StorageCondition"]].drop_duplicates().itertuples(index=False):
            self.zones[(wh, cond)].append(zone)
        for key in self.zones:
            self.zones[key].sort()

        self._build_demand(w)
        self._build_fefo_rates(w)
        self._open_lots(w, delivery_all)

    # --- demand per warehouse + medicine per calendar month, from history
    def _build_demand(self, w):
        stocked = w[w["InventoryStatus"].isin(["Available", "Near expiry", "Depleted"])]
        daily = (stocked.groupby(["WarehouseID", "MedicineID", "SnapshotDate"])["ShippedQuantityPacks"]
                 .sum().reset_index())
        daily["month"] = daily["SnapshotDate"].dt.month
        daily["year"] = daily["SnapshotDate"].dt.year
        latest_year = daily["year"].max()
        recent = daily[daily["year"] == latest_year]
        self.rate_recent = recent.groupby(["WarehouseID", "MedicineID", "month"])["ShippedQuantityPacks"].mean().to_dict()
        self.rate_month = daily.groupby(["WarehouseID", "MedicineID", "month"])["ShippedQuantityPacks"].mean().to_dict()
        self.rate_pair = daily.groupby(["WarehouseID", "MedicineID"])["ShippedQuantityPacks"].mean().to_dict()
        self.rate_med = daily.groupby("MedicineID")["ShippedQuantityPacks"].mean().to_dict()

    def demand_rate(self, wh, med, month):
        for table, key in ((self.rate_recent, (wh, med, month)), (self.rate_month, (wh, med, month)),
                           (self.rate_pair, (wh, med))):
            if key in table:
                return table[key]
        return self.rate_med.get(med, 50.0)

    # --- non-FEFO picks happen at each warehouse's historical rate
    def _build_fefo_rates(self, w):
        picks = w[w["ShippedQuantityPacks"] > 0]
        rate = picks.groupby("WarehouseID")["FEFOComplianceFlag"].apply(lambda s: (s == "N").mean())
        # history counts every pick; here a wrong pick is only possible when two
        # or more lots are on the shelf (~15% of pick days), so scale it up
        self.non_fefo_prob = (rate * 6).clip(upper=0.5).to_dict()

    # --- stock that is still on the shelf at the end of the original data
    def _open_lots(self, w, delivery_all):
        last = w[w["SnapshotDate"] == self.last_date]
        last = last[~last["InventoryStatus"].isin(["Depleted", "Expired"]) & (last["ClosingQuantityPacks"] > 0)]
        self.lots = []
        for r in last.itertuples(index=False):
            self.lots.append({
                "lot": r.WarehouseLotID, "shipment": r.InboundShipmentID,
                "line": r.InboundShipmentLineNumber, "batch": r.ProductionBatchID,
                "med": r.MedicineID, "gtin": r.GTIN14, "wh": r.WarehouseID,
                "zone": r.StorageZoneID, "cond": r.StorageCondition,
                "expiry": pd.Timestamp(r.BatchExpiryDate), "bin": int(r.AllocatedBinCapacityPacks),
                "closing": int(r.ClosingQuantityPacks),
                "available_from": self.last_date + pd.Timedelta(days=1)
                if r.InventoryStatus == "Quarantined" else self.last_date,
            })
        # delivery lines that arrive after the original data ends
        received_lines = set(zip(w["InboundShipmentID"], w["InboundShipmentLineNumber"].astype(str)))
        pending = delivery_all[~delivery_all.apply(
            lambda r: (r["ShipmentID"], str(r["ShipmentLineNumber"])) in received_lines, axis=1)]
        pending = pending[pd.to_datetime(pending["ActualDeliveryDate"]) > self.last_date]
        self.arrivals = defaultdict(list)
        for r in pending.sort_values(["ActualDeliveryDate", "ShipmentID", "ShipmentLineNumber"]).itertuples(index=False):
            self.arrivals[pd.Timestamp(r.ActualDeliveryDate)].append(r)

    def capacity(self, wh, day):
        change = CAPACITY_CHANGES.get(wh)
        if change and day >= change[0]:
            return change[1]
        return self.warehouses[wh]["capacity"]

    # --- one row of 04_warehouse_data.csv
    def _row(self, ids, lot, day, **q):
        dte = (lot["expiry"] - day).days
        row = {
            "InventorySnapshotID": ids.snapshot_id(), "SnapshotDate": _fmt(day),
            "WarehouseLotID": lot["lot"], "InboundShipmentID": lot["shipment"],
            "InboundShipmentLineNumber": lot["line"], "ProductionBatchID": lot["batch"],
            "MedicineID": lot["med"], "GTIN14": lot["gtin"], "WarehouseID": lot["wh"],
            "WarehouseGLN": self.warehouses[lot["wh"]]["gln"],
            "WarehouseName": self.warehouses[lot["wh"]]["name"],
            "StorageZoneID": lot["zone"], "StorageCondition": lot["cond"],
            "BatchExpiryDate": _fmt(lot["expiry"]), "DaysToExpiry": max(dte, 0),
            "OpeningQuantityPacks": 0, "ReceivedQuantityPacks": 0, "PutawayQuantityPacks": 0,
            "QuarantineQuantityPacks": 0, "AvailableQuantityPacks": 0, "ReservedQuantityPacks": 0,
            "PickedQuantityPacks": 0, "ShippedQuantityPacks": 0, "TransferInQuantityPacks": 0,
            "TransferOutQuantityPacks": 0, "DamagedQuantityPacks": 0, "ExpiredQuantityPacks": 0,
            "AdjustmentQuantityPacks": 0, "ClosingQuantityPacks": 0,
            "StockoutFlag": "N", "NearExpiryFlag": "Y" if 0 < dte <= 180 else "N",
            "FEFOComplianceFlag": "Y", "CycleCountPerformedFlag": "N", "CycleCountVariancePacks": 0,
            "DockToStockHours": "", "OrderPickingAccuracyPct": "",
            "AllocatedBinCapacityPacks": lot["bin"],
            "WarehouseTotalCapacityPacks": self.capacity(lot["wh"], day),
            "InventoryStatus": "Available", "WarehouseActivityStatus": "Storage monitoring",
            "SourceSystem": "WMS_DAILY_SNAPSHOT_SIMULATED",
        }
        row.update(q)
        return row

    def _receive(self, ids, line, day):
        rng = self.rng
        med, wh = line.MedicineID, line.DestinationWarehouseID
        cond = "2-8 C" if med in self.cold_chain else "15-25 C"
        zones = self.zones.get((wh, cond)) or self.zones[(wh, "15-25 C")]
        received = int(line.ReceivedQuantityPacks)
        damaged = min(received, int(round(received * rng.uniform(0.0005, 0.002))))
        putaway = received - damaged
        lot = {
            "lot": ids.lot_id(), "shipment": line.ShipmentID, "line": int(line.ShipmentLineNumber),
            "batch": line.ProductionBatchID, "med": med, "gtin": line.GTIN14, "wh": wh,
            "zone": zones[int(rng.integers(len(zones)))], "cond": cond,
            "expiry": self.expiry.get(line.ProductionBatchID, day + pd.DateOffset(months=24)),
            "bin": int(np.ceil(putaway * rng.uniform(1.15, 1.17) / 100) * 100),
            "closing": putaway,
            "available_from": day + pd.Timedelta(days=int(rng.integers(1, 4))),
        }
        row = self._row(ids, lot, day, ReceivedQuantityPacks=received, PutawayQuantityPacks=putaway,
                        QuarantineQuantityPacks=putaway, DamagedQuantityPacks=damaged,
                        ClosingQuantityPacks=putaway, InventoryStatus="Quarantined",
                        WarehouseActivityStatus="Receive and putaway",
                        DockToStockHours=round(rng.uniform(5, 15), 1))
        return lot, row

    def run(self, until, ids):
        """Simulate every day up to `until`, return all rows as a DataFrame."""
        rng = self.rng
        rows = []
        day = self.last_date + pd.Timedelta(days=1)
        while day <= until:
            new_lots = []
            for line in self.arrivals.get(day, []):
                lot, row = self._receive(ids, line, day)
                new_lots.append(lot)
                rows.append(row)

            still_open = []
            sellable = defaultdict(list)
            day_rows = {}
            for lot in self.lots:
                opening = lot["closing"]
                if (lot["expiry"] - day).days <= 0:
                    rows.append(self._row(ids, lot, day, OpeningQuantityPacks=opening,
                                          ExpiredQuantityPacks=opening, StockoutFlag="Y",
                                          InventoryStatus="Expired",
                                          WarehouseActivityStatus="Expiry disposal pending"))
                    continue
                if day < lot["available_from"]:
                    rows.append(self._row(ids, lot, day, OpeningQuantityPacks=opening,
                                          QuarantineQuantityPacks=opening, ClosingQuantityPacks=opening,
                                          InventoryStatus="Quarantined"))
                    still_open.append(lot)
                    continue
                sellable[(lot["wh"], lot["med"])].append(lot)
                day_rows[lot["lot"]] = {"opening": opening, "shipped": 0, "fefo": "Y"}
                still_open.append(lot)

            # demand for each warehouse + medicine, picked FEFO
            for (wh, med), lots in sellable.items():
                lots.sort(key=lambda x: (x["expiry"], x["lot"]))
                demand = int(round(self.demand_rate(wh, med, day.month) * rng.uniform(0.85, 1.15)))
                order = list(lots)
                if len(order) > 1 and rng.random() < self.non_fefo_prob.get(wh, 0.2):
                    pick = order.pop(int(rng.integers(1, len(order))))
                    order.insert(0, pick)
                    day_rows[pick["lot"]]["fefo"] = "N"
                for lot in order:
                    if demand <= 0:
                        break
                    take = min(demand, lot["closing"])
                    lot["closing"] -= take
                    day_rows[lot["lot"]]["shipped"] = take
                    demand -= take

            self.lots = []
            for lot in still_open:
                info = day_rows.get(lot["lot"])
                if info is None:          # quarantined today
                    self.lots.append(lot)
                    continue
                q = {"OpeningQuantityPacks": info["opening"], "ShippedQuantityPacks": info["shipped"],
                     "FEFOComplianceFlag": info["fefo"]}
                closing = lot["closing"]
                if closing > 0 and rng.random() < 0.011:
                    q["DamagedQuantityPacks"] = d = min(closing, int(rng.integers(1, 10)))
                    closing -= d
                if closing > 0 and rng.random() < 0.006:
                    q["TransferOutQuantityPacks"] = t = min(closing, int(rng.integers(1, 100)))
                    closing -= t
                if closing > 0 and rng.random() < 0.003:
                    q["TransferInQuantityPacks"] = t = int(rng.integers(1, 100))
                    closing += t
                if closing > 0 and rng.random() < 0.035:
                    q["CycleCountPerformedFlag"] = "Y"
                    variance = int(rng.choice([-1, 0, 0, 0, 0, 0, 0, 1, 2]))
                    variance = max(variance, -closing)
                    q["CycleCountVariancePacks"] = variance
                    q["AdjustmentQuantityPacks"] = variance
                    closing += variance
                lot["closing"] = closing
                q["ClosingQuantityPacks"] = closing
                if info["shipped"] > 0:
                    q["PickedQuantityPacks"] = int(round(info["shipped"] * rng.uniform(0.93, 0.99)))
                    q["OrderPickingAccuracyPct"] = round(rng.uniform(97.5, 100.0), 2)
                    q["WarehouseActivityStatus"] = "Pick and dispatch"
                if q.get("CycleCountPerformedFlag") == "Y":
                    q["WarehouseActivityStatus"] = "Cycle count"
                if closing == 0:
                    q["InventoryStatus"] = "Depleted"
                    q["StockoutFlag"] = "Y"
                else:
                    reserved = int(round(closing * rng.uniform(0.05, 0.18)))
                    q["ReservedQuantityPacks"] = reserved
                    q["AvailableQuantityPacks"] = closing - reserved
                    if (lot["expiry"] - day).days <= 180:
                        q["InventoryStatus"] = "Near expiry"
                    self.lots.append(lot)
                rows.append(self._row(ids, lot, day, **q))

            self.lots.extend(new_lots)
            day += pd.Timedelta(days=1)

        out = pd.DataFrame(rows, columns=self.columns)
        return out


# -------------------------------------------------------------- bad rows
def _add_bad_rows(df, rng, date_col, qty_col):
    """Break ~0.2% of rows on purpose so validation has something to reject."""
    if df.empty:
        return df
    df = df.astype(object)
    n_bad = max(1, int(len(df) * BAD_ROW_SHARE))
    idx = rng.choice(df.index, size=n_bad, replace=False)
    for k, i in enumerate(idx):
        problem = k % 3
        if problem == 0:
            df.at[i, "MedicineID"] = None
        elif problem == 1:
            df.at[i, date_col] = "2026-13-45"
        else:
            df.at[i, qty_col] = "-5"
    return df


# -------------------------------------------------------------------- main
def build(refresh_no, source_dir):
    """Simulate everything from the end of the original data up to the end of
    `refresh_no`, and return only the rows that belong to that refresh."""
    start, end = period(refresh_no)
    read = lambda f: pd.read_csv(os.path.join(source_dir, f), dtype=str, keep_default_na=False)
    master, mfg, delivery, warehouse = read(MASTER_FILE), read(MFG_FILE), read(DELIVERY_FILE), read(WAREHOUSE_FILE)

    ids = IdCounters(mfg, delivery, warehouse)
    new_mfg, new_delivery = [], []
    for q in range(1, refresh_no + 1):
        rng = np.random.default_rng(2000 + q)
        m, id_map = generate_manufacturing(mfg, q, ids, rng)
        d = generate_delivery(delivery, m, id_map, ids, rng)
        new_mfg.append(m)
        new_delivery.append(d)
    new_mfg = pd.concat(new_mfg, ignore_index=True)
    new_delivery = pd.concat(new_delivery, ignore_index=True)

    sim = WarehouseSimulator(master, warehouse,
                             pd.concat([mfg, new_mfg], ignore_index=True),
                             pd.concat([delivery, new_delivery], ignore_index=True),
                             np.random.default_rng(3000))
    snapshots = sim.run(end, ids)

    created = pd.to_datetime(new_mfg["RecordCreatedTimestampUTC"].str[:10])
    delivered = pd.to_datetime(new_delivery["ActualDeliveryDate"])
    snap_dates = pd.to_datetime(snapshots["SnapshotDate"])
    return {
        "manufacturing": new_mfg[(created >= start) & (created <= end)].reset_index(drop=True),
        "delivery": new_delivery[(delivered >= start) & (delivered <= end)].reset_index(drop=True),
        "warehouse": snapshots[(snap_dates >= start) & (snap_dates <= end)].reset_index(drop=True),
    }


def run(refresh_no, source_dir, out_dir, seed=None):
    start, end = period(refresh_no)
    parts = build(refresh_no, source_dir)
    rng = np.random.default_rng(seed if seed is not None else 5000 + refresh_no)
    outputs = {
        "manufacturing": (_add_bad_rows(parts["manufacturing"], rng, "OrderDate", "ActualQuantityPacks"),
                          "02_manufacturing_data"),
        "delivery": (_add_bad_rows(parts["delivery"], rng, "ActualDeliveryDate", "ShippedQuantityPacks"),
                     "03_manufacturer_delivery_data"),
        "warehouse": (_add_bad_rows(parts["warehouse"], rng, "SnapshotDate", "ClosingQuantityPacks"),
                      "04_warehouse_data"),
    }
    os.makedirs(out_dir, exist_ok=True)
    stamp = datetime.now().strftime("%Y%m%d%H%M%S")
    stats = []
    for source, (df, prefix) in outputs.items():
        name = f"{prefix}_R{refresh_no}_{stamp}.csv"
        tmp = os.path.join(out_dir, name + ".tmp")
        df.to_csv(tmp, index=False)
        os.replace(tmp, os.path.join(out_dir, name))
        stats.append({"refresh_no": refresh_no, "source_name": source,
                      "period_start": start.date(), "period_end": end.date(),
                      "rows_generated": len(df), "file_name": name})
        print(f"[generator] {source:14s} {len(df):>7,} rows -> {name}")
    return stats


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--refresh", type=int, required=True)
    p.add_argument("--source-dir", default="data/source")
    p.add_argument("--out-dir", default="data/incoming")
    p.add_argument("--seed", type=int, default=None)
    a = p.parse_args()
    run(a.refresh, a.source_dir, a.out_dir, a.seed)
