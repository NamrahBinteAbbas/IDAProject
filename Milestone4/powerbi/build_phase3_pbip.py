"""
Builds the Phase 3 Power BI project (IER_Phase3_Dashboards.pbip) from the CSV files
in data/bi_exports.

    python build_phase3_pbip.py [path\\to\\data\\bi_exports]

The export folder becomes the default of the Power BI parameter `ExportFolder`
(Transform data -> Edit parameters to point it somewhere else later).
Re-running the script rewrites the .Report and .SemanticModel folders.
"""
import csv
import json
import os
import re
import sys
import uuid

HERE = os.path.dirname(os.path.abspath(__file__))
EXPORTS = os.path.abspath(sys.argv[1]) if len(sys.argv) > 1 else os.path.abspath(
    os.path.join(HERE, "..", "data", "bi_exports"))
NAME = "IER_Phase3_Dashboards"

# --------------------------------------------------------------------------------------
# Palette
# --------------------------------------------------------------------------------------
NAVY, NAVY2 = "#0B2545", "#13315C"
SUB = "#A9D6E5"
BG, WHITE, BORDER = "#EEF2F6", "#FFFFFF", "#D9E2EC"
INK, MUTED, GRID = "#1B2A3A", "#5C6B7A", "#E6EBF0"
TEAL, BLUE, CYAN, PURPLE = "#1B998B", "#2E86DE", "#48CAE4", "#7B5EA7"
GREEN, AMBER, ORANGE, RED, GREY = "#2BA84A", "#F6AE2D", "#F26419", "#D7263D", "#8D99AE"

SEVERITY_COLOURS = {"Minor": AMBER, "Major": ORANGE, "Critical": RED}
STATUS_COLOURS = {"Intact": GREEN, "Minor excursion": AMBER, "Review required": ORANGE,
                  "Quarantine review": RED, "Not monitored": GREY}
CARRIER_COLOURS = {"MedExpress Air Cargo": BLUE, "SecureCold Transport": TEAL,
                   "BlueLine Healthcare Freight": CYAN, "NorthStar Medical Logistics": PURPLE,
                   "Continental Pharma Transport": AMBER, "Not delivered yet": GREY, "Unknown": GREY}
TYPE_COLOURS = {"High temperature": RED, "Low temperature": BLUE, "Humidity": CYAN, "Shock": PURPLE}
ZONE_COLOURS = {"Cold": BLUE, "Ambient": AMBER}
LAYER_COLOURS = {"staging": BLUE, "mart": TEAL, "lake": PURPLE}

# --------------------------------------------------------------------------------------
# Semantic model
# --------------------------------------------------------------------------------------
DT_RE = re.compile(r"^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}")
D_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
INT_RE = re.compile(r"^-?\d+$")
NUM_RE = re.compile(r"^-?\d+(\.\d+)?([eE][-+]?\d+)?$")


def profile(path):
    """Infer a Power BI type for every column of a CSV file."""
    with open(path, encoding="utf-8", newline="") as f:
        rows = list(csv.reader(f))
    head, data = rows[0], rows[1:]
    types = {}
    for i, c in enumerate(head):
        vals = [r[i] for r in data if i < len(r) and r[i] != ""]
        if not vals:
            types[c] = "text"
        elif all(D_RE.match(v) for v in vals):
            types[c] = "date"
        elif all(DT_RE.match(v) for v in vals):
            types[c] = "datetime"
        elif all(v in ("true", "false") for v in vals):
            types[c] = "bool"
        elif all(INT_RE.match(v) for v in vals) and len(max(vals, key=len)) < 15:
            types[c] = "int"
        elif all(NUM_RE.match(v) for v in vals):
            types[c] = "number"
        else:
            types[c] = "text"
    return head, types


M_TYPE = {"text": "type text", "int": "Int64.Type", "number": "type number",
          "bool": "type logical", "date": "type date"}
TOM_TYPE = {"text": "string", "int": "int64", "number": "double", "bool": "boolean",
            "date": "dateTime", "datetime": "dateTime"}


def csv_query(file, head, types, extra_steps=""):
    simple = [f'{{"{c}", {M_TYPE[t]}}}' for c, t in types.items() if t != "datetime"]
    dts = [f'{{"{c}", each if _ = null then null else DateTime.FromText(Text.Start(_, 19), '
           f'[Format="yyyy-MM-dd HH:mm:ss", Culture="en-US"]), type datetime}}'
           for c, t in types.items() if t == "datetime"]
    m = ("let\n"
         f'    Source = Csv.Document(File.Contents(ExportFolder & "{file}"), '
         '[Delimiter=",", Encoding=65001, QuoteStyle=QuoteStyle.Csv]),\n'
         "    Promoted = Table.PromoteHeaders(Source, [PromoteAllScalars=true]),\n"
         '    Blanks = Table.ReplaceValue(Promoted, "", null, Replacer.ReplaceValue, Table.ColumnNames(Promoted)),\n'
         f'    Typed = Table.TransformColumnTypes(Blanks, {{{", ".join(simple)}}}, "en-US"),\n')
    last = "Typed"
    if dts:
        m += f"    DateTimes = Table.TransformColumns(Typed, {{{', '.join(dts)}}}),\n"
        last = "DateTimes"
    steps = [s.strip() for s in extra_steps.strip().split("\n") if s.strip()]
    for s in steps:
        nm, expr = s.split("=", 1)
        m += f"    {nm.strip()} = {expr.strip().replace('{prev}', last)},\n"
        last = nm.strip()
    m += f"    Final = {last}\nin\n    Final"
    return m


class Model:
    def __init__(self):
        self.tables, self.rels, self.order = [], [], ["ExportFolder"]

    def table(self, name, m, columns, measures=(), hidden=False):
        t = {"name": name, "lineageTag": name, "columns": [], "partitions": [
            {"name": name, "mode": "import", "source": {"type": "m", "expression": m}}],
            "measures": []}
        if hidden:
            t["isHidden"] = True
        for c in columns:
            col = {"name": c["name"], "dataType": c["type"], "sourceColumn": c["name"],
                   "lineageTag": f"{name}-{c['name']}", "summarizeBy": c.get("sum", "none")}
            for k in ("formatString", "sortByColumn", "isHidden"):
                if k in c:
                    col[k] = c[k]
            t["columns"].append(col)
        for ms in measures:
            mm = {"name": ms[0], "expression": ms[1], "lineageTag": f"m-{name}-{ms[0]}"}
            if len(ms) > 2 and ms[2]:
                mm["formatString"] = ms[2]
            if len(ms) > 3:
                mm["displayFolder"] = ms[3]
            t["measures"].append(mm)
        self.tables.append(t)
        self.order.append(name)
        return t

    def rel(self, ft, fc, tt, tc):
        self.rels.append({"name": f"rel{len(self.rels):02d}_{ft}_{tt}", "fromTable": ft,
                          "fromColumn": fc, "toTable": tt, "toColumn": tc})


def cols_from(types, overrides=None, sort_by=None, hide=()):
    overrides, sort_by = overrides or {}, sort_by or {}
    out = []
    for c, t in types.items():
        d = {"name": c, "type": TOM_TYPE[t]}
        if t == "date":
            d["formatString"] = "dd mmm yyyy"
        elif t == "datetime":
            d["formatString"] = "dd mmm yyyy hh:nn"
        elif t == "int":
            d["formatString"] = "#,0"
        elif t == "number":
            d["formatString"] = "#,0.00"
        if c in sort_by:
            d["sortByColumn"] = sort_by[c]
        if c in hide:
            d["isHidden"] = True
        d.update(overrides.get(c, {}))
        out.append(d)
    return out


def load(model, name, file, extra_steps="", extra_cols=(), measures=(), overrides=None,
         sort_by=None, force_text=(), hidden=False):
    head, types = profile(os.path.join(EXPORTS, file))
    for c in force_text:
        types[c] = "text"
    m = csv_query(file.replace("/", "\\"), head, types, extra_steps)
    cols = cols_from(types, overrides, sort_by) + list(extra_cols)
    return model.table(name, m, cols, measures, hidden)


def build_model():
    md = Model()
    pct, num0, num1, num2, usd, usd0 = "0.0%", "#,0", "#,0.0", "#,0.00", "$#,0.00", "$#,0"

    # ---------------- dimensions ----------------
    cal = ("let\n    StartDate = #date(2023, 1, 1),\n    EndDate = #date(2026, 12, 31),\n"
           "    Dates = List.Dates(StartDate, Duration.Days(EndDate - StartDate) + 1, #duration(1, 0, 0, 0)),\n"
           '    T = Table.FromList(Dates, Splitter.SplitByNothing(), {"Date"}),\n'
           '    Typed = Table.TransformColumnTypes(T, {{"Date", type date}}),\n'
           '    AddYear = Table.AddColumn(Typed, "Year", each Text.From(Date.Year([Date])), type text),\n'
           '    AddQuarter = Table.AddColumn(AddYear, "YearQuarter", each Text.From(Date.Year([Date])) & " Q" & Text.From(Date.QuarterOfYear([Date])), type text),\n'
           '    AddYM = Table.AddColumn(AddQuarter, "YearMonth", each Date.ToText([Date], "yyyy-MM", "en-US"), type text),\n'
           '    AddMonthName = Table.AddColumn(AddYM, "Month", each Date.ToText([Date], "MMM yy", "en-US"), type text),\n'
           '    AddMS = Table.AddColumn(AddMonthName, "MonthStart", each Date.StartOfMonth([Date]), type date),\n'
           '    AddMonthNo = Table.AddColumn(AddMS, "MonthKey", each Date.Year([Date]) * 100 + Date.Month([Date]), Int64.Type),\n'
           '    AddRefresh = Table.AddColumn(AddMonthNo, "DataLoad", each if [Date] < #date(2026, 1, 1) then "R0 Original (2023-25)" else if [Date] < #date(2026, 4, 1) then "R1 Jan-Mar 2026" else if [Date] < #date(2026, 7, 1) then "R2 Apr-Jun 2026" else if [Date] < #date(2026, 10, 1) then "R3 Jul-Sep 2026" else "R4 Oct-Dec 2026", type text)\n'
           "in\n    AddRefresh")
    md.table("Calendar", cal, [
        {"name": "Date", "type": "dateTime", "formatString": "dd mmm yyyy"},
        {"name": "Year", "type": "string"}, {"name": "YearQuarter", "type": "string"},
        {"name": "YearMonth", "type": "string"},
        {"name": "Month", "type": "string", "sortByColumn": "MonthKey"},
        {"name": "MonthStart", "type": "dateTime", "formatString": "mmm yyyy"},
        {"name": "MonthKey", "type": "int64", "isHidden": True},
        {"name": "DataLoad", "type": "string"}])

    wh = ("let\n"
          '    Source = Csv.Document(File.Contents(ExportFolder & "bi_shipment_cold_chain.csv"), [Delimiter=",", Encoding=65001, QuoteStyle=QuoteStyle.Csv]),\n'
          "    Promoted = Table.PromoteHeaders(Source, [PromoteAllScalars=true]),\n"
          '    Picked = Table.SelectColumns(Promoted, {"WarehouseID", "WarehouseName", "Region"}),\n'
          '    Distinct = Table.Distinct(Picked, {"WarehouseID"}),\n'
          '    Typed = Table.TransformColumnTypes(Distinct, {{"WarehouseID", type text}, {"WarehouseName", type text}, {"Region", type text}})\n'
          "in\n    Typed")
    md.table("Warehouse", wh, [{"name": "WarehouseID", "type": "string"},
                               {"name": "WarehouseName", "type": "string"},
                               {"name": "Region", "type": "string"}])

    car = ("let\n"
           '    Ship = Csv.Document(File.Contents(ExportFolder & "bi_shipment_cold_chain.csv"), [Delimiter=",", Encoding=65001, QuoteStyle=QuoteStyle.Csv]),\n'
           '    ShipT = Table.SelectColumns(Table.PromoteHeaders(Ship, [PromoteAllScalars=true]), {"CarrierName", "TransportMode"}),\n'
           '    Trn = Csv.Document(File.Contents(ExportFolder & "bi_transit_heatmap_hourly.csv"), [Delimiter=",", Encoding=65001, QuoteStyle=QuoteStyle.Csv]),\n'
           '    TrnT = Table.SelectColumns(Table.PromoteHeaders(Trn, [PromoteAllScalars=true]), {"CarrierName", "TransportMode"}),\n'
           '    Lot = Csv.Document(File.Contents(ExportFolder & "bi_lot_traceability.csv"), [Delimiter=",", Encoding=65001, QuoteStyle=QuoteStyle.Csv]),\n'
           '    LotT = Table.SelectColumns(Table.PromoteHeaders(Lot, [PromoteAllScalars=true]), {"CarrierName", "TransportMode"}),\n'
           '    Exc = Csv.Document(File.Contents(ExportFolder & "bi_device_status.csv"), [Delimiter=",", Encoding=65001, QuoteStyle=QuoteStyle.Csv]),\n'
           '    ExcT = Table.SelectColumns(Table.PromoteHeaders(Exc, [PromoteAllScalars=true]), {"CarrierName", "TransportMode"}),\n'
           "    All = Table.Combine({ShipT, TrnT, LotT, ExcT}),\n"
           '    NonBlank = Table.SelectRows(All, each [CarrierName] <> null and [CarrierName] <> ""),\n'
           '    Distinct = Table.Distinct(NonBlank, {"CarrierName"}),\n'
           '    Typed = Table.TransformColumnTypes(Distinct, {{"CarrierName", type text}, {"TransportMode", type text}})\n'
           "in\n    Typed")
    md.table("Carrier", car, [{"name": "CarrierName", "type": "string"},
                              {"name": "TransportMode", "type": "string"}])

    zone = ("let\n"
            '    Source = Csv.Document(File.Contents(ExportFolder & "bi_zone_heatmap_daily.csv"), [Delimiter=",", Encoding=65001, QuoteStyle=QuoteStyle.Csv]),\n'
            "    Promoted = Table.PromoteHeaders(Source, [PromoteAllScalars=true]),\n"
            '    Picked = Table.SelectColumns(Promoted, {"StorageZoneID", "ZoneLabel", "ZoneType", "StorageCondition", "WarehouseID"}),\n'
            '    Distinct = Table.Distinct(Picked, {"StorageZoneID"}),\n'
            '    Typed = Table.TransformColumnTypes(Distinct, {{"StorageZoneID", type text}, {"ZoneLabel", type text}, {"ZoneType", type text}, {"StorageCondition", type text}, {"WarehouseID", type text}})\n'
            "in\n    Typed")
    md.table("Zone", zone, [{"name": n, "type": "string"} for n in
                            ("StorageZoneID", "ZoneLabel", "ZoneType", "StorageCondition", "WarehouseID")])

    hm = ('let\n    Source = #table(type table [Metric = text, MetricSort = Int64.Type], '
          '{{"Temperature", 1}, {"Humidity", 2}})\nin\n    Source')
    md.table("HeatMetric", hm, [{"name": "Metric", "type": "string", "sortByColumn": "MetricSort"},
                                {"name": "MetricSort", "type": "int64", "isHidden": True}])

    # ---------------- refresh info ----------------
    load(md, "RefreshInfo", "bi_refresh_info.csv", measures=[
        ("Data As Of", '"Sensor data to " & FORMAT ( MAX ( RefreshInfo[LatestSensorTimeUTC] ), "dd mmm yyyy hh:nn" ) & " UTC  ·  mart loaded " & FORMAT ( MAX ( RefreshInfo[LatestStreamLoadUTC] ), "dd mmm yyyy hh:nn" ) & " UTC"', None, "Refresh"),
        ("Sensor Readings in Mart", "SUM ( RefreshInfo[SensorReadings] )", num0, "Refresh"),
        ("Exposure Hours in Mart", "SUM ( RefreshInfo[ExposureHours] )", num0, "Refresh"),
        ("Devices in Mart", "SUM ( RefreshInfo[Devices] )", num0, "Refresh")])
    load(md, "LiveRefreshInfo", "live/live_refresh_info.csv", measures=[
        ("Live As Of", '"Live sensor time " & FORMAT ( MAX ( LiveRefreshInfo[LatestSensorTimeUTC] ), "dd mmm yyyy hh:nn" ) & " UTC  ·  stream loaded " & FORMAT ( MAX ( LiveRefreshInfo[LatestStreamLoadUTC] ), "dd mmm hh:nn:ss" ) & " UTC"', None, "Live")])

    # ---------------- zone heatmaps ----------------
    heat_colour = ('VAR v = {v} RETURN IF ( ISBLANK ( v ), BLANK (), SWITCH ( TRUE (), v <= 0, "#DFF3E4", '
                   'v < 0.005, "#FFF4C2", v < 0.02, "#FDD49E", v < 0.05, "#FC8D59", v < 0.15, "#E34A33", "#B30000" ) )')
    load(md, "ZoneDaily", "bi_zone_heatmap_daily.csv", sort_by={"WorstStatus": "WorstStatusSort"},
         force_text=["Year"], measures=[
             ("Zone Minutes Monitored", "SUM ( ZoneDaily[MinutesMonitored] )", num0, "Zone"),
             ("Zone % Time Out of Range", "DIVIDE ( SUM ( ZoneDaily[MinutesOutOfRange] ), SUM ( ZoneDaily[MinutesMonitored] ) )", "0.00%", "Zone"),
             ("Zone % Humidity Out of Range", "DIVIDE ( SUM ( ZoneDaily[MinutesHumidityOutOfRange] ), SUM ( ZoneDaily[MinutesMonitored] ) )", "0.00%", "Zone"),
             ("Zone Hours Out of Range", "DIVIDE ( SUM ( ZoneDaily[MinutesOutOfRange] ), 60 ) + 0", num1, "Zone"),
             ("Zone Humidity Hours Out of Range", "DIVIDE ( SUM ( ZoneDaily[MinutesHumidityOutOfRange] ), 60 ) + 0", num1, "Zone"),
             ("Zone Degree-Minutes", "SUM ( ZoneDaily[DegreeMinutesOutOfRange] ) + 0", num0, "Zone"),
             ("Zone MKT (C)", "VAR s = SUM ( ZoneDaily[MKTSumExp] ) VAR n = SUM ( ZoneDaily[MinutesMonitored] ) RETURN IF ( s > 0 && n > 0, 10000 / - LN ( DIVIDE ( s, n ) ) - 273.15 )", "0.00", "Zone"),
             ("Zone Avg Temp (C)", "AVERAGE ( ZoneDaily[AvgTempC] )", "0.00", "Zone"),
             ("Zones Monitored", "DISTINCTCOUNT ( ZoneDaily[StorageZoneID] )", num0, "Zone"),
             ("Zone Excursion Days", "CALCULATE ( COUNTROWS ( ZoneDaily ), ZoneDaily[MinutesOutOfRange] > 0 ) + 0", num0, "Zone"),
             ("Zone Heat Value", 'IF ( SELECTEDVALUE ( HeatMetric[Metric], "Temperature" ) = "Humidity", [Zone % Humidity Out of Range], [Zone % Time Out of Range] )', "0.0%", "Zone"),
             ("Zone Heat Colour", heat_colour.format(v="[Zone Heat Value]"), None, "Zone"),
             ("Heat Metric Label", '"Showing: % of monitored time out of the " & IF ( SELECTEDVALUE ( HeatMetric[Metric], "Temperature" ) = "Humidity", "humidity limit", "temperature range" )', None, "Zone")])
    load(md, "ZoneHourly", "bi_zone_heatmap_hourly_last90d.csv",
         sort_by={"HourLabel": "HourOfDay", "ExposureStatus": "ExposureStatusSort"},
         force_text=["Year"], measures=[
             ("Hourly % Time Out of Range", "DIVIDE ( SUM ( ZoneHourly[MinutesOutOfRange] ), SUM ( ZoneHourly[MinutesMonitored] ) )", "0.00%", "Zone hourly"),
             ("Hourly % Humidity Out of Range", "DIVIDE ( SUM ( ZoneHourly[MinutesHumidityOutOfRange] ), SUM ( ZoneHourly[MinutesMonitored] ) )", "0.00%", "Zone hourly"),
             ("Hourly Hours Out of Range", "DIVIDE ( SUM ( ZoneHourly[MinutesOutOfRange] ), 60 ) + 0", num1, "Zone hourly"),
             ("Hourly Humidity Hours Out of Range", "DIVIDE ( SUM ( ZoneHourly[MinutesHumidityOutOfRange] ), 60 ) + 0", num1, "Zone hourly"),
             ("Hourly MKT (C)", "VAR s = SUM ( ZoneHourly[MKTSumExp] ) VAR n = SUM ( ZoneHourly[MinutesMonitored] ) RETURN IF ( s > 0 && n > 0, 10000 / - LN ( DIVIDE ( s, n ) ) - 273.15 )", "0.00", "Zone hourly"),
             ("Hourly Avg Temp (C)", "AVERAGE ( ZoneHourly[AvgTempC] )", "0.00", "Zone hourly"),
             ("Hourly Avg Humidity (%)", "AVERAGE ( ZoneHourly[AvgHumidityPct] )", "0.0", "Zone hourly"),
             ("Hourly Door Opens", "SUM ( ZoneHourly[DoorOpenReadings] ) + 0", num0, "Zone hourly"),
             ("Hourly Heat Value", 'IF ( SELECTEDVALUE ( HeatMetric[Metric], "Temperature" ) = "Humidity", [Hourly % Humidity Out of Range], [Hourly % Time Out of Range] )', "0.0%", "Zone hourly"),
             ("Hourly Heat Colour", heat_colour.format(v="[Hourly Heat Value]"), None, "Zone hourly")])

    # ---------------- transit ----------------
    load(md, "TransitHourly", "bi_transit_heatmap_hourly.csv", sort_by={"HourLabel": "HourOfDay"},
         force_text=["Year"],
         extra_steps="""
            AddWh = Table.AddColumn({prev}, "WarehouseID", each if [Lane] = null or not Text.Contains([Lane], "->") then null else Text.Trim(Text.AfterDelimiter([Lane], "->")), type text)
            AddBucketSort = Table.AddColumn(AddWh, "TripBucketSort", each Number.IntegerDivide([HourOfTrip], 12), Int64.Type)
            AddBucket = Table.AddColumn(AddBucketSort, "TripWindow", each Text.From([TripBucketSort] * 12) & "-" & Text.From([TripBucketSort] * 12 + 12) & "h", type text)
            AddCold = Table.AddColumn(AddBucket, "ColdChainCargo", each if [ColdChainRequired] = "Y" then "2-8 C cargo" else if [ColdChainRequired] = "N" then "Ambient cargo" else "Not known yet", type text)
         """,
         extra_cols=[{"name": "WarehouseID", "type": "string"},
                     {"name": "TripBucketSort", "type": "int64", "isHidden": True},
                     {"name": "TripWindow", "type": "string", "sortByColumn": "TripBucketSort"},
                     {"name": "ColdChainCargo", "type": "string"}],
         measures=[
             ("Trips Monitored", "DISTINCTCOUNT ( TransitHourly[ShipmentID] )", num0, "Transit"),
             ("Transit Hours Monitored", "DIVIDE ( SUM ( TransitHourly[MinutesMonitored] ), 60 )", num0, "Transit"),
             ("Transit % Time Out of Range", "DIVIDE ( SUM ( TransitHourly[MinutesOutOfRange] ), SUM ( TransitHourly[MinutesMonitored] ) )", "0.00%", "Transit"),
             ("Transit Hours Out of Range", "DIVIDE ( SUM ( TransitHourly[MinutesOutOfRange] ), 60 ) + 0", num1, "Transit"),
             ("Transit Shock Alerts", "SUM ( TransitHourly[ShockAlertReadings] ) + 0", num0, "Transit"),
             ("Transit Door Opens", "SUM ( TransitHourly[DoorOpenReadings] ) + 0", num0, "Transit"),
             ("Transit Avg Temp (C)", "AVERAGE ( TransitHourly[AvgTempC] )", "0.00", "Transit"),
             ("Transit Max Shock (g)", "MAX ( TransitHourly[MaxShockG] )", "0.00", "Transit"),
             ("Shock Alerts per 1000 Trip Hours", "DIVIDE ( SUM ( TransitHourly[ShockAlertReadings] ) * 1000, DIVIDE ( SUM ( TransitHourly[MinutesMonitored] ), 60 ) )", num2, "Transit"),
             ("Transit Temp Colour", heat_colour.format(v="[Transit % Time Out of Range]"), None, "Transit"),
             ("Shock Colour", 'VAR v = [Transit Shock Alerts] RETURN IF ( ISBLANK ( [Trips Monitored] ), BLANK (), SWITCH ( TRUE (), v = 0, "#EEF0FA", v <= 2, "#D4CCEB", v <= 5, "#A98FD6", v <= 10, "#7B5EA7", "#4B2C7F" ) )', None, "Transit")])

    # ---------------- excursions ----------------
    load(md, "Excursions", "bi_excursion_events.csv",
         sort_by={"Severity": "SeveritySort", "StartHour": "StartHourNo"}, force_text=["Year"],
         extra_steps="""
            AddZoneType = Table.AddColumn({prev}, "ZoneType", each if [StorageZoneID] = null then "In transit" else if Text.Contains([StorageZoneID], "COLD") then "Cold zone" else "Ambient zone", type text)
            AddHour = Table.AddColumn(AddZoneType, "StartHourNo", each Number.From(Text.Start([StartHour], 2)), Int64.Type)
            AddAsset = Table.AddColumn(AddHour, "Asset", each if [StorageZoneID] <> null then [StorageZoneID] else [ShipmentID], type text)
            AddOngoing = Table.AddColumn(AddAsset, "Status", each if [IsOngoing] then "Ongoing" else "Ended", type text)
         """,
         extra_cols=[{"name": "ZoneType", "type": "string"},
                     {"name": "StartHourNo", "type": "int64", "isHidden": True},
                     {"name": "Asset", "type": "string"}, {"name": "Status", "type": "string"}],
         measures=[
             ("Excursions", "COUNTROWS ( Excursions ) + 0", num0, "Excursions"),
             ("Critical Excursions", 'CALCULATE ( COUNTROWS ( Excursions ), Excursions[Severity] = "Critical" ) + 0', num0, "Excursions"),
             ("Major Excursions", 'CALCULATE ( COUNTROWS ( Excursions ), Excursions[Severity] = "Major" ) + 0', num0, "Excursions"),
             ("Minor Excursions", 'CALCULATE ( COUNTROWS ( Excursions ), Excursions[Severity] = "Minor" ) + 0', num0, "Excursions"),
             ("Temperature Excursions", 'CALCULATE ( COUNTROWS ( Excursions ), Excursions[ExcursionType] IN { "High temperature", "Low temperature" } ) + 0', num0, "Excursions"),
             ("Ongoing Excursions", "CALCULATE ( COUNTROWS ( Excursions ), Excursions[IsOngoing] = TRUE () ) + 0", num0, "Excursions"),
             ("Packs at Risk", "SUM ( Excursions[PacksAtRisk] ) + 0", num0, "Excursions"),
             ("Value at Risk (USD)", "SUM ( Excursions[ValueAtRiskUSD] ) + 0", usd0, "Excursions"),
             ("Avg Excursion Duration (h)", "AVERAGE ( Excursions[DurationHours] )", "0.0", "Excursions"),
             ("Total Excursion Hours", "SUM ( Excursions[DurationHours] ) + 0", num0, "Excursions"),
             ("Critical Share %", "DIVIDE ( [Critical Excursions], [Excursions] )", pct, "Excursions"),
             ("Severity Colour", 'SWITCH ( SELECTEDVALUE ( Excursions[Severity] ), "Critical", "#F8C9CF", "Major", "#FDD9C4", "Minor", "#FDEFC6", BLANK () )', None, "Excursions")])

    # ---------------- shipments / OTIF ----------------
    load(md, "Shipments", "bi_shipment_cold_chain.csv", force_text=["SSCC18"],
         extra_steps="""
            AddPackMiles = Table.AddColumn({prev}, "PackMiles", each [ShippedPacks] * [DistanceMiles], type number)
            AddOtif = Table.AddColumn(AddPackMiles, "OTIFResult", each if [OTIF] = 1 then "OTIF" else if [OnTime] = 0 and [InFull] = 0 then "Late and short" else if [OnTime] = 0 then "Late" else "Not in full", type text)
            AddCold = Table.AddColumn(AddOtif, "ColdChainCargo", each if [ColdChainRequired] = "Y" then "2-8 C cargo" else "Ambient cargo", type text)
            AddReason = Table.AddColumn(AddCold, "MainException", each if [ExceptionReasons] = null then "No exception" else Text.Trim(Text.BeforeDelimiter([ExceptionReasons], ",")), type text)
         """,
         extra_cols=[{"name": "PackMiles", "type": "double", "formatString": "#,0"},
                     {"name": "OTIFResult", "type": "string"},
                     {"name": "ColdChainCargo", "type": "string"},
                     {"name": "MainException", "type": "string"}],
         measures=[
             ("Shipments", "COUNTROWS ( Shipments ) + 0", num0, "OTIF"),
             ("OTIF %", "DIVIDE ( SUM ( Shipments[OTIF] ), COUNTROWS ( Shipments ) )", pct, "OTIF"),
             ("On-time %", "DIVIDE ( SUM ( Shipments[OnTime] ), COUNTROWS ( Shipments ) )", pct, "OTIF"),
             ("In-full %", "DIVIDE ( SUM ( Shipments[InFull] ), COUNTROWS ( Shipments ) )", pct, "OTIF"),
             ("Late Shipments", "CALCULATE ( COUNTROWS ( Shipments ), Shipments[OnTime] = 0 ) + 0", num0, "OTIF"),
             ("Avg Delay (days)", "AVERAGE ( Shipments[DeliveryDelayDays] )", "0.00", "OTIF"),
             ("Freight Cost (USD)", "SUM ( Shipments[FreightCostUSD] ) + 0", usd0, "Freight"),
             ("Freight per Pack (USD)", "DIVIDE ( SUM ( Shipments[FreightCostUSD] ), SUM ( Shipments[ShippedPacks] ) )", "$#,0.000", "Freight"),
             ("Freight per Mile (USD)", "DIVIDE ( SUM ( Shipments[FreightCostUSD] ), SUM ( Shipments[DistanceMiles] ) )", usd, "Freight"),
             ("Cost per 1000 Pack-Miles (USD)", "DIVIDE ( SUM ( Shipments[FreightCostUSD] ) * 1000, SUM ( Shipments[PackMiles] ) )", "$#,0.000", "Freight"),
             ("Packs Shipped", "SUM ( Shipments[ShippedPacks] ) + 0", num0, "Freight"),
             ("Damaged Packs", "SUM ( Shipments[DamagedPacks] ) + 0", num0, "OTIF"),
             ("Shock Events", "SUM ( Shipments[ShockEvents] ) + 0", num0, "Cold chain"),
             ("Shocks per 100 Shipments", "DIVIDE ( SUM ( Shipments[ShockEvents] ) * 100, COUNTROWS ( Shipments ) )", "0.0", "Cold chain"),
             ("Shipments Needing Review", 'CALCULATE ( COUNTROWS ( Shipments ), Shipments[ColdChainStatus] <> "Intact" ) + 0', num0, "Cold chain"),
             ("Avg Transit MKT (C)", "AVERAGE ( Shipments[TransitMKTC] )", "0.00", "Cold chain"),
             ("Cargo Value (USD)", "SUM ( Shipments[CargoValueUSD] ) + 0", usd0, "Cold chain"),
             ("OTIF Target", "0.95", pct, "OTIF"),
             ("OTIF Colour", 'VAR p = [OTIF %] RETURN IF ( ISBLANK ( p ), BLANK (), SWITCH ( TRUE (), p >= 0.95, "#BFE8C6", p >= 0.9, "#E4F4E6", p >= 0.8, "#FDECC0", p >= 0.7, "#FBD3B5", "#F8C9CF" ) )', None, "OTIF")])

    # ---------------- lots ----------------
    load(md, "Lots", "bi_lot_traceability.csv", sort_by={"ColdChainStatus": "StatusSort"},
         extra_steps="""
            AddSort = Table.AddColumn({prev}, "StatusSort", each if [ColdChainStatus] = "Intact" then 1 else if [ColdChainStatus] = "Minor excursion" then 2 else if [ColdChainStatus] = "Review required" then 3 else if [ColdChainStatus] = "Quarantine review" then 4 else 5, Int64.Type)
            AddCC = Table.AddColumn(AddSort, "ProductType", each if [ColdChainFlag] then "Cold chain (2-8 C)" else "Ambient (15-25 C)", type text)
            AddStock = Table.AddColumn(AddCC, "LotState", each if [ExitDate] = null then "In stock" else "Exited", type text)
         """,
         extra_cols=[{"name": "StatusSort", "type": "int64", "isHidden": True},
                     {"name": "ProductType", "type": "string"}, {"name": "LotState", "type": "string"}],
         measures=[
             ("Lots Traced", "COUNTROWS ( Lots ) + 0", num0, "Traceability"),
             ("Lots Intact %", 'DIVIDE ( CALCULATE ( COUNTROWS ( Lots ), Lots[ColdChainStatus] = "Intact" ), COUNTROWS ( Lots ) )', pct, "Traceability"),
             ("Lots Needing QA Review", 'CALCULATE ( COUNTROWS ( Lots ), Lots[ColdChainStatus] IN { "Review required", "Quarantine review" } ) + 0', num0, "Traceability"),
             ("Lots in Quarantine Review", 'CALCULATE ( COUNTROWS ( Lots ), Lots[ColdChainStatus] = "Quarantine review" ) + 0', num0, "Traceability"),
             ("Value Under Review (USD)", "SUM ( Lots[ValueUnderReviewUSD] ) + 0", usd0, "Traceability"),
             ("Current Stock Value (USD)", "SUM ( Lots[CurrentValueUSD] ) + 0", usd0, "Traceability"),
             ("Packs Received", "SUM ( Lots[ReceivedPacks] ) + 0", num0, "Traceability"),
             ("Packs Expired", "SUM ( Lots[PacksExpired] ) + 0", num0, "Traceability"),
             ("Avg Release-to-Stock (days)", "AVERAGE ( Lots[ReleaseToStockDays] )", "0.0", "Traceability"),
             ("Lot Excursions", "SUM ( Lots[ExcursionCount] ) + 0", num0, "Traceability"),
             ("Lot Status Colour", 'SWITCH ( SELECTEDVALUE ( Lots[ColdChainStatus] ), "Intact", "#DFF3E4", "Minor excursion", "#FDEFC6", "Review required", "#FDD9C4", "Quarantine review", "#F8C9CF", BLANK () )', None, "Traceability")])

    # ---------------- live ----------------
    load(md, "DeviceStatus", "live/live_device_status.csv",
         extra_steps="""
            AddAsset = Table.AddColumn({prev}, "Asset", each if [AssetType] = "WarehouseZone" then "Warehouse zone" else "Truck / shipment", type text)
            AddLimits = Table.AddColumn(AddAsset, "AllowedRange", each Text.From([AllowedMinTempC]) & " to " & Text.From([AllowedMaxTempC]) & " C", type text)
         """,
         extra_cols=[{"name": "Asset", "type": "string"}, {"name": "AllowedRange", "type": "string"}],
         measures=[
             ("Loggers", "COUNTROWS ( DeviceStatus ) + 0", num0, "Live"),
             ("Loggers Reporting", 'CALCULATE ( COUNTROWS ( DeviceStatus ), DeviceStatus[ConnectionStatus] = "Reporting" ) + 0', num0, "Live"),
             ("Loggers Silent", 'CALCULATE ( COUNTROWS ( DeviceStatus ), DeviceStatus[ConnectionStatus] = "Silent" ) + 0', num0, "Live"),
             ("Loggers Not In Range", 'CALCULATE ( COUNTROWS ( DeviceStatus ), DeviceStatus[CurrentStatus] <> "In range" ) + 0', num0, "Live"),
             ("Open Excursions (Live)", "SUM ( DeviceStatus[OpenExcursions] ) + 0", num0, "Live"),
             ("Value On Board Reporting (USD)", 'CALCULATE ( SUM ( DeviceStatus[ValueOnBoardUSD] ), DeviceStatus[ConnectionStatus] = "Reporting" ) + 0', usd0, "Live"),
             ("Device Status Colour", 'SWITCH ( SELECTEDVALUE ( DeviceStatus[CurrentStatus] ), "In range", "#DFF3E4", "Shock", "#E2D9F3", BLANK (), BLANK (), "#F8C9CF" )', None, "Live")])
    load(md, "LiveHeatmap", "live/live_heatmap.csv",
         extra_steps="""
            AddSort = Table.AddColumn({prev}, "HourSort", each 1000 - [HoursAgo], Int64.Type)
            AddCol = Table.AddColumn(AddSort, "Hour", each DateTime.ToText([HourStartUTC], "dd", "en-US") & " " & DateTime.ToText([HourStartUTC], "HH", "en-US") & "h", type text)
            AddStatus = Table.AddColumn(AddCol, "StatusSort", each if [ExposureStatus] = "Temperature excursion" then 3 else if Text.Contains([ExposureStatus], "umid") then 2 else if [ExposureStatus] = "Shock" then 1 else 0, Int64.Type)
            AddAsset = Table.AddColumn(AddStatus, "Asset", each if [AssetType] = "WarehouseZone" then "Warehouse zone" else "Truck / shipment", type text)
         """,
         extra_cols=[{"name": "HourSort", "type": "int64", "isHidden": True},
                     {"name": "Hour", "type": "string", "sortByColumn": "HourSort"},
                     {"name": "StatusSort", "type": "int64", "isHidden": True},
                     {"name": "Asset", "type": "string"}],
         measures=[
             ("Live Max Temp (C)", "MAX ( LiveHeatmap[MaxTempC] )", "0.0", "Live"),
             ("Live Hours Out of Range", "DIVIDE ( SUM ( LiveHeatmap[MinutesOutOfRange] ), 60 ) + 0", num1, "Live"),
             ("Live Shock Hours", 'CALCULATE ( COUNTROWS ( LiveHeatmap ), LiveHeatmap[ExposureStatus] = "Shock" ) + 0', num0, "Live"),
             ("Live Cell Colour", 'VAR s = MAX ( LiveHeatmap[StatusSort] ) RETURN IF ( ISBLANK ( s ), BLANK (), SWITCH ( s, 3, "#D7263D", 2, "#48CAE4", 1, "#7B5EA7", "#BFE8C6" ) )', None, "Live")])
    load(md, "OpenAlerts", "live/live_open_alerts.csv", force_text=["alert_id"],
         sort_by={"severity": "SeveritySort"},
         extra_steps="""
            AddSort = Table.AddColumn({prev}, "SeveritySort", each if [severity] = "Critical" then 3 else if [severity] = "Major" then 2 else 1, Int64.Type)
         """,
         extra_cols=[{"name": "SeveritySort", "type": "int64", "isHidden": True}],
         measures=[
             ("Open Alerts", "COUNTROWS ( OpenAlerts ) + 0", num0, "Live"),
             ("Critical Open Alerts", 'CALCULATE ( COUNTROWS ( OpenAlerts ), OpenAlerts[severity] = "Critical" ) + 0', num0, "Live"),
             ("Avg Alert Latency (s)", "AVERAGE ( OpenAlerts[alert_latency_sec] )", "0.00", "Live"),
             ("Alert Value at Risk (USD)", "SUM ( OpenAlerts[value_at_risk_usd] ) + 0", usd0, "Live"),
             ("Alert Severity Colour", 'SWITCH ( SELECTEDVALUE ( OpenAlerts[severity] ), "Critical", "#F8C9CF", "Major", "#FDD9C4", BLANK () )', None, "Live")])

    # ---------------- DE: refresh labels ----------------
    refresh_label = ('if {n} = null then "Other" else if {n} = 0 then "R0 Original (2023-25)" else if {n} = 1 then "R1 Jan-Mar 2026" '
                     'else if {n} = 2 then "R2 Apr-Jun 2026" else if {n} = 3 then "R3 Jul-Sep 2026" '
                     'else if {n} = 4 then "R4 Oct-Dec 2026" else "R" & Text.From({n})')

    load(md, "StreamBatchLog", "de_stream_batch_log.csv", force_text=["log_id"],
         extra_steps=f"""
            AddSeq = Table.AddColumn({{prev}}, "BatchSeq", each Number.From([log_id]), Int64.Type)
            AddType = Table.AddColumn(AddSeq, "BatchType", each if [is_backfill] = "t" then "Historical backfill" else "Live micro-batch", type text)
            AddNo = Table.AddColumn(AddType, "RefreshNo", each if [is_backfill] = "t" then 0 else try Number.From(Text.BetweenDelimiters([file_name], "_R", "_")) otherwise null, Int64.Type)
            AddLabel = Table.AddColumn(AddNo, "Refresh", each {refresh_label.format(n="[RefreshNo]")}, type text)
            AddBad = Table.AddColumn(AddLabel, "RowsRejected", each [rows_malformed] + [rows_duplicate], Int64.Type)
         """,
         extra_cols=[{"name": "BatchSeq", "type": "int64", "formatString": "0"},
                     {"name": "BatchType", "type": "string"},
                     {"name": "RefreshNo", "type": "int64", "isHidden": True},
                     {"name": "Refresh", "type": "string", "sortByColumn": "RefreshNo"},
                     {"name": "RowsRejected", "type": "int64", "formatString": "#,0"}],
         measures=[
             ("Micro-batches", "COUNTROWS ( StreamBatchLog ) + 0", num0, "Stream"),
             ("Stream Rows Received", "SUM ( StreamBatchLog[rows_received] ) + 0", num0, "Stream"),
             ("Stream Rows Loaded", "SUM ( StreamBatchLog[rows_loaded] ) + 0", num0, "Stream"),
             ("Malformed Rows", "SUM ( StreamBatchLog[rows_malformed] ) + 0", num0, "Stream"),
             ("Duplicate Rows", "SUM ( StreamBatchLog[rows_duplicate] ) + 0", num0, "Stream"),
             ("Late-arriving Rows", "SUM ( StreamBatchLog[rows_late] ) + 0", num0, "Stream"),
             ("Malformed %", "DIVIDE ( SUM ( StreamBatchLog[rows_malformed] ), SUM ( StreamBatchLog[rows_received] ) )", "0.000%", "Stream"),
             ("Stream Throughput (events/s)", "DIVIDE ( SUM ( StreamBatchLog[rows_received] ), SUM ( StreamBatchLog[duration_sec] ) )", num0, "Stream"),
             ("Avg Staging Latency (s)", "AVERAGE ( StreamBatchLog[latency_avg_sec] )", "0.000", "Stream"),
             ("Max Staging Latency (s)", "MAX ( StreamBatchLog[latency_max_sec] )", "0.000", "Stream"),
             ("Avg End-to-End Latency to Mart (s)", "AVERAGE ( StreamBatchLog[mart_latency_avg_sec] )", "0.000", "Stream"),
             ("Stream Success Rate %", 'DIVIDE ( CALCULATE ( COUNTROWS ( StreamBatchLog ), StreamBatchLog[status] = "SUCCESS" ), COUNTROWS ( StreamBatchLog ) )', pct, "Stream")])
    load(md, "StreamMetrics", "de_stream_metrics.csv",
         measures=[("Rows per Minute", "SUM ( StreamMetrics[rows_received] ) + 0", num0, "Stream")])

    load(md, "LoadLog", "de_batch_load_log.csv", force_text=["log_id", "error_message"],
         extra_steps=f"""
            AddNo = Table.AddColumn({{prev}}, "RefreshNo", each try Number.From(Text.BetweenDelimiters([file_name], "_R", "_")) otherwise null, Int64.Type)
            AddLabel = Table.AddColumn(AddNo, "Refresh", each {refresh_label.format(n="[RefreshNo]")}, type text)
            AddSource = Table.AddColumn(AddLabel, "SourceFile", each if [source_name] = "master" then "01 Master" else if [source_name] = "manufacturing" then "02 Manufacturing" else if [source_name] = "delivery" then "03 Mfr delivery" else if [source_name] = "warehouse" then "04 Warehouse snapshots" else [source_name], type text)
            AddOk = Table.AddColumn(AddSource, "IsSuccess", each [status] = "SUCCESS", type logical)
         """,
         extra_cols=[{"name": "RefreshNo", "type": "int64", "isHidden": True},
                     {"name": "Refresh", "type": "string", "sortByColumn": "RefreshNo"},
                     {"name": "SourceFile", "type": "string"}, {"name": "IsSuccess", "type": "boolean"}],
         measures=[
             ("Files Loaded", "COUNTROWS ( LoadLog ) + 0", num0, "Ingestion"),
             ("Rows Read", "SUM ( LoadLog[rows_read] ) + 0", num0, "Ingestion"),
             ("Rows Loaded", "SUM ( LoadLog[rows_loaded] ) + 0", num0, "Ingestion"),
             ("Rows Rejected", "SUM ( LoadLog[rows_rejected] ) + 0", num0, "Ingestion"),
             ("Reject Rate %", "DIVIDE ( SUM ( LoadLog[rows_rejected] ), SUM ( LoadLog[rows_read] ) )", "0.00%", "Ingestion"),
             ("Batch Success Rate %", "DIVIDE ( CALCULATE ( COUNTROWS ( LoadLog ), LoadLog[IsSuccess] = TRUE () ), COUNTROWS ( LoadLog ) )", pct, "Ingestion"),
             ("Load Duration (s)", "SUM ( LoadLog[duration_sec] ) + 0", "0.000", "Ingestion"),
             ("Avg Load Duration (s)", "AVERAGE ( LoadLog[duration_sec] )", "0.000", "Ingestion"),
             ("Load Rows per Second", "DIVIDE ( SUM ( LoadLog[rows_loaded] ), SUM ( LoadLog[duration_sec] ) )", num0, "Ingestion")])

    load(md, "RejectedRows", "de_rejected_rows_summary.csv",
         extra_steps="""
            AddSource = Table.AddColumn({prev}, "Source", each if [source_name] = "iot" then "07 IoT stream" else if [source_name] = "manufacturing" then "02 Manufacturing" else if [source_name] = "delivery" then "03 Mfr delivery" else if [source_name] = "warehouse" then "04 Warehouse snapshots" else [source_name], type text)
            AddPipe = Table.AddColumn(AddSource, "Pipeline", each if [source_name] = "iot" then "Stream" else "Batch", type text)
         """,
         extra_cols=[{"name": "Source", "type": "string"}, {"name": "Pipeline", "type": "string"}],
         measures=[("Rejected Rows (by reason)", "SUM ( RejectedRows[rows_rejected] ) + 0", num0, "Ingestion")])

    load(md, "StorageMetrics", "de_storage_metrics.csv", force_text=["metric_id"],
         extra_steps="""
            AddTable = Table.AddColumn({prev}, "TableKey", each if Text.StartsWith([table_name], "fact_sensor_reading") then "lake.fact_sensor_reading" else if Text.StartsWith([table_name], "fact_thermal_exposure_hourly") then "lake.fact_thermal_exposure_hourly" else [table_name], type text)
            Buf = Table.Buffer(AddTable)
            Latest = Table.Group(Buf, {"TableKey"}, {{"LatestAt", each List.Max([captured_at]), type datetime}})
            Joined = Table.NestedJoin(Buf, {"TableKey"}, Latest, {"TableKey"}, "L", JoinKind.LeftOuter)
            Expanded = Table.ExpandTableColumn(Joined, "L", {"LatestAt"})
            AddLatest = Table.AddColumn(Expanded, "IsLatest", each [captured_at] = [LatestAt], type logical)
            AddTotal = Table.AddColumn(AddLatest, "IsTotal", each Text.Contains([table_name], "TOTAL"), type logical)
            AddKind = Table.AddColumn(AddTotal, "ObjectKind", each if [IsTotal] then "File total" else if [layer] = "staging" then "Staging table" else if [layer] = "lake" then "Parquet dataset" else if Text.StartsWith([table_name], "Fact_") then "Fact table" else if Text.StartsWith([table_name], "Dim") then "Dimension" else "Summary table", type text)
            AddDomain = Table.AddColumn(AddKind, "SourceDomain", each let t = [table_name] in if Text.Contains(t, "master") or t = "DimMedicine" then "01 Master" else if Text.Contains(t, "manufacturing") or t = "DimBatch" then "02 Manufacturing" else if Text.Contains(t, "delivery") or t = "Fact_Shipment" or t = "DimShipment" or t = "DimCarrier" or t = "agg_shipment_cargo" then "03 Mfr delivery" else if Text.Contains(t, "warehouse") or Text.Contains(t, "Inventory") or t = "DimWarehouse" or t = "DimStorageZone" or t = "agg_zone_stock_daily" or t = "Fact_Lot_Traceability" then "04 Warehouse" else if [IsTotal] then "Total" else "07 IoT sensors", type text)
            AddCap = Table.AddColumn(AddDomain, "Capture", each DateTime.ToText([captured_at], "dd MMM HH:mm:ss", "en-US"), type text)
            AddCapSort = Table.AddColumn(AddCap, "CaptureSort", each Number.From([captured_at]), type number)
            Typed2 = Table.TransformColumnTypes(AddCapSort, {{"LatestAt", type datetime}})
         """,
         extra_cols=[{"name": "TableKey", "type": "string"},
                     {"name": "LatestAt", "type": "dateTime", "isHidden": True},
                     {"name": "IsLatest", "type": "boolean"}, {"name": "IsTotal", "type": "boolean"},
                     {"name": "ObjectKind", "type": "string"}, {"name": "SourceDomain", "type": "string"},
                     {"name": "Capture", "type": "string", "sortByColumn": "CaptureSort"},
                     {"name": "CaptureSort", "type": "double", "isHidden": True}],
         measures=[
             ("Rows Stored", "CALCULATE ( SUM ( StorageMetrics[row_count] ), StorageMetrics[IsLatest] = TRUE (), StorageMetrics[IsTotal] = FALSE () ) + 0", num0, "Storage"),
             ("Staging Rows", 'CALCULATE ( SUM ( StorageMetrics[row_count] ), StorageMetrics[IsLatest] = TRUE (), StorageMetrics[layer] = "staging", StorageMetrics[IsTotal] = FALSE () ) + 0', num0, "Storage"),
             ("Mart Fact Rows", 'CALCULATE ( SUM ( StorageMetrics[row_count] ), StorageMetrics[IsLatest] = TRUE (), StorageMetrics[ObjectKind] = "Fact table" ) + 0', num0, "Storage"),
             ("Lake Rows", 'CALCULATE ( SUM ( StorageMetrics[row_count] ), StorageMetrics[IsLatest] = TRUE (), StorageMetrics[layer] = "lake" ) + 0', num0, "Storage"),
             ("Postgres Size (MB)", 'CALCULATE ( SUM ( StorageMetrics[size_mb] ), StorageMetrics[IsLatest] = TRUE (), StorageMetrics[table_name] = "POSTGRES DATABASE TOTAL" ) + 0', num1, "Storage"),
             ("DuckDB Size (MB)", 'CALCULATE ( SUM ( StorageMetrics[size_mb] ), StorageMetrics[IsLatest] = TRUE (), StorageMetrics[table_name] = "DUCKDB FILE TOTAL" ) + 0', num1, "Storage"),
             ("Lake Size (MB)", 'CALCULATE ( SUM ( StorageMetrics[size_mb] ), StorageMetrics[IsLatest] = TRUE (), StorageMetrics[layer] = "lake" ) + 0', num1, "Storage"),
             ("Total Footprint (MB)", "[Postgres Size (MB)] + [DuckDB Size (MB)] + [Lake Size (MB)]", num1, "Storage"),
             ("Size (MB)", "SUM ( StorageMetrics[size_mb] )", num1, "Storage"),
             ("Footprint at Capture (MB)", 'CALCULATE ( SUM ( StorageMetrics[size_mb] ), StorageMetrics[ObjectKind] IN { "File total", "Parquet dataset" } )', num1, "Storage"),
             ("Rows (capture)", "SUM ( StorageMetrics[row_count] )", num0, "Storage"),
             ("Date Coverage (days)", "CALCULATE ( MAX ( StorageMetrics[coverage_days] ), StorageMetrics[IsLatest] = TRUE () )", num0, "Storage"),
             ("Coverage Span", 'VAR f = CALCULATE ( MIN ( StorageMetrics[first_date] ), StorageMetrics[IsLatest] = TRUE () ) VAR l = CALCULATE ( MAX ( StorageMetrics[last_date] ), StorageMetrics[IsLatest] = TRUE () ) RETURN IF ( ISBLANK ( f ), BLANK (), FORMAT ( f, "mmm yyyy" ) & " - " & FORMAT ( l, "mmm yyyy" ) )', None, "Storage")])

    load(md, "QueryLog", "de_query_log.csv", force_text=["query_log_id", "error_message"],
         extra_steps="""
            AddWidget = Table.AddColumn({prev}, "WidgetLabel", each [query_id] & "  " & [widget], type text)
            AddOk = Table.AddColumn(AddWidget, "IsSuccess", each [status] = "SUCCESS", type logical)
            AddRun = Table.AddColumn(AddOk, "Run", each DateTime.ToText([executed_at], "dd MMM HH:mm", "en-US") & " (" & [batch_id] & ")", type text)
         """,
         extra_cols=[{"name": "WidgetLabel", "type": "string"}, {"name": "IsSuccess", "type": "boolean"},
                     {"name": "Run", "type": "string"}],
         measures=[
             ("Queries Executed", "COUNTROWS ( QueryLog ) + 0", num0, "Query"),
             ("Avg Query Time (ms)", "AVERAGE ( QueryLog[duration_ms] )", num1, "Query"),
             ("Max Query Time (ms)", "MAX ( QueryLog[duration_ms] )", num1, "Query"),
             ("Avg Query Time (s)", "DIVIDE ( AVERAGE ( QueryLog[duration_ms] ), 1000 )", "0.000", "Query"),
             ("Failed Queries", "CALCULATE ( COUNTROWS ( QueryLog ), QueryLog[IsSuccess] = FALSE () ) + 0", num0, "Query"),
             ("Query Error Rate %", "DIVIDE ( [Failed Queries], [Queries Executed] ) + 0", "0.0%", "Query"),
             ("Queries Under 1s %", "DIVIDE ( CALCULATE ( COUNTROWS ( QueryLog ), QueryLog[duration_ms] < 1000 ), [Queries Executed] )", pct, "Query"),
             ("Rows Returned", "SUM ( QueryLog[rows_returned] ) + 0", num0, "Query"),
             ("Query Runs", "DISTINCTCOUNT ( QueryLog[executed_at] )", num0, "Query")])

    pipeline_step = """
            AddPipe = Table.AddColumn({prev}, "Pipeline", each if Text.StartsWith([batch_id], "stream") or [batch_id] = "backfill_run" then "Stream pipeline (every minute)" else "Batch pipeline (every 5 min)", type text)
    """
    load(md, "TransformLog", "de_transform_log.csv", force_text=["log_id", "error_message"],
         extra_steps=pipeline_step,
         extra_cols=[{"name": "Pipeline", "type": "string"}],
         measures=[
             ("Transform Runs", "DISTINCTCOUNT ( TransformLog[batch_id] )", num0, "Transform"),
             ("Transform Duration (s)", "SUM ( TransformLog[duration_sec] ) + 0", "0.00", "Transform"),
             ("Avg Step Duration (s)", "AVERAGE ( TransformLog[duration_sec] )", "0.000", "Transform"),
             ("Rows Transformed", "SUM ( TransformLog[rows_affected] ) + 0", num0, "Transform")])
    load(md, "DQResults", "de_dq_results.csv", force_text=["check_id", "expected"],
         extra_steps=pipeline_step + """
            AddPassed = Table.AddColumn(AddPipe, "IsPassed", each [passed] = "t", type logical)
            AddResult = Table.AddColumn(AddPassed, "Result", each if [IsPassed] then "Passed" else "Failed", type text)
         """,
         extra_cols=[{"name": "Pipeline", "type": "string"}, {"name": "IsPassed", "type": "boolean"},
                     {"name": "Result", "type": "string"}],
         measures=[
             ("DQ Checks Run", "COUNTROWS ( DQResults ) + 0", num0, "Quality"),
             ("DQ Checks Passed", "CALCULATE ( COUNTROWS ( DQResults ), DQResults[IsPassed] = TRUE () ) + 0", num0, "Quality"),
             ("DQ Checks Failed", "CALCULATE ( COUNTROWS ( DQResults ), DQResults[IsPassed] = FALSE () ) + 0", num0, "Quality"),
             ("DQ Pass Rate %", "DIVIDE ( [DQ Checks Passed], [DQ Checks Run] )", pct, "Quality")])
    load(md, "GenerationLog", "de_generation_log.csv", force_text=["gen_id"],
         extra_steps=f"""
            AddLabel = Table.AddColumn({{prev}}, "Refresh", each {refresh_label.format(n="[refresh_no]")}, type text)
            AddSource = Table.AddColumn(AddLabel, "Source", each if [source_name] = "master" then "01 Master" else if [source_name] = "manufacturing" then "02 Manufacturing" else if [source_name] = "delivery" then "03 Mfr delivery" else if [source_name] = "warehouse" then "04 Warehouse snapshots" else "07 IoT sensors", type text)
         """,
         sort_by={},
         extra_cols=[{"name": "Refresh", "type": "string", "sortByColumn": "refresh_no"},
                     {"name": "Source", "type": "string"}],
         measures=[("Rows Generated", "SUM ( GenerationLog[rows_generated] ) + 0", num0, "Generation"),
                   ("Files Generated", "COUNTROWS ( GenerationLog ) + 0", num0, "Generation")])
    load(md, "AlertLog", "de_excursion_alerts.csv", force_text=["alert_id"],
         extra_steps="""
            AddAsset = Table.AddColumn({prev}, "Asset", each if [asset_type] = "WarehouseZone" then "Warehouse zone" else "Truck / shipment", type text)
            AddMode = Table.AddColumn(AddAsset, "RaisedBy", each if [first_emitted_at] = null then "Historical backfill" else "Live stream", type text)
         """,
         extra_cols=[{"name": "Asset", "type": "string"}, {"name": "RaisedBy", "type": "string"}],
         measures=[
             ("Alerts Raised", "COUNTROWS ( AlertLog ) + 0", num0, "Alerts"),
             ("Critical Alerts", 'CALCULATE ( COUNTROWS ( AlertLog ), AlertLog[severity] = "Critical" ) + 0', num0, "Alerts"),
             ("Alert Latency Avg (s)", "AVERAGE ( AlertLog[alert_latency_sec] )", "0.00", "Alerts"),
             ("Max Alert Latency (s)", "MAX ( AlertLog[alert_latency_sec] )", "0.00", "Alerts")])

    # ---------------- relationships ----------------
    for t, c in [("ZoneDaily", "EventDate"), ("ZoneHourly", "EventDate"), ("TransitHourly", "EventDate"),
                 ("Excursions", "StartDate"), ("Shipments", "DispatchDate"), ("Lots", "FirstStockDate")]:
        md.rel(t, c, "Calendar", "Date")
    md.rel("Zone", "WarehouseID", "Warehouse", "WarehouseID")
    md.rel("ZoneDaily", "StorageZoneID", "Zone", "StorageZoneID")
    md.rel("ZoneHourly", "StorageZoneID", "Zone", "StorageZoneID")
    for t in ("Excursions", "Shipments", "TransitHourly", "Lots", "DeviceStatus"):
        md.rel(t, "WarehouseID", "Warehouse", "WarehouseID")
        md.rel(t, "CarrierName", "Carrier", "CarrierName")
    md.rel("LiveHeatmap", "DeviceID", "DeviceStatus", "DeviceID")
    md.rel("OpenAlerts", "device_id", "DeviceStatus", "DeviceID")

    folder = EXPORTS.rstrip("\\/") + "\\"
    bim = {"compatibilityLevel": 1567, "model": {
        "culture": "en-US",
        "dataAccessOptions": {"legacyRedirects": True, "returnErrorValuesAsNull": True},
        "defaultPowerBIDataSourceVersion": "powerBI_V3", "sourceQueryCulture": "en-US",
        "tables": md.tables, "relationships": md.rels,
        "expressions": [{"name": "ExportFolder", "kind": "m", "lineageTag": "param-ExportFolder",
                         "expression": '"' + folder + '"' + ' meta [IsParameterQuery=true, Type="Text", IsParameterQueryRequired=true]'}],
        "annotations": [{"name": "PBI_QueryOrder", "value": json.dumps(md.order)},
                        {"name": "__PBI_TimeIntelligenceEnabled", "value": "0"},
                        {"name": "PBIDesktopVersion", "value": "2.140.0"}]}}
    return bim, {t["name"]: {c["name"] for c in t["columns"]} | {m["name"] for m in t["measures"]}
                 for t in md.tables}, {t["name"]: {m["name"] for m in t["measures"]} for t in md.tables}


# --------------------------------------------------------------------------------------
# Report helpers (legacy report.json layout, same as the Phase 2 project)
# --------------------------------------------------------------------------------------
def L(v):
    return {"expr": {"Literal": {"Value": v}}}


def S(s):
    return L("'" + s.replace("'", "''") + "'")


def C(hexv):
    return {"solid": {"color": L("'" + hexv + "'")}}


def B(b):
    return L("true" if b else "false")


def D(n):
    return L(f"{n}D")


FIELDS, MEASURES = {}, {}


def is_measure(t, f):
    return f in MEASURES[t]


def fexpr(t, f, src=None):
    ref = {"SourceRef": {"Source": src}} if src else {"SourceRef": {"Entity": t}}
    if f not in FIELDS.get(t, ()):
        raise KeyError(f"{t}[{f}] not in model")
    return {"Measure" if is_measure(t, f) else "Column": {"Expression": ref, "Property": f}}


def query(fields, order=None):
    """fields: list of 'Table.Field'."""
    ents = []
    for q in fields:
        t = q.split(".", 1)[0]
        if t not in ents:
            ents.append(t)
    alias = {t: f"t{i}" for i, t in enumerate(ents)}
    sel = []
    for q in fields:
        t, f = q.split(".", 1)
        sel.append({**fexpr(t, f, alias[t]), "Name": q})
    pq = {"Version": 2, "From": [{"Name": alias[t], "Entity": t, "Type": 0} for t in ents], "Select": sel}
    if order:
        q, direction = order
        t, f = q.split(".", 1)
        if t not in alias:
            alias[t] = f"t{len(alias)}"
            pq["From"].append({"Name": alias[t], "Entity": t, "Type": 0})
        pq["OrderBy"] = [{"Direction": 2 if direction == "desc" else 1, "Expression": fexpr(t, f, alias[t])}]
    return pq


def title_obj(text, size=11):
    return [{"properties": {"show": B(True), "text": S(text), "fontColor": C(INK), "fontSize": D(size),
                            "bold": B(True), "fontFamily": S("Segoe UI Semibold")}}]


def frame(title=None, bg=WHITE, border=True, radius=10, shadow=True):
    vc = {"background": [{"properties": {"show": B(True), "color": C(bg), "transparency": D(0)}}],
          "border": [{"properties": {"show": B(border), "color": C(BORDER), "radius": D(radius)}}],
          "dropShadow": [{"properties": {"show": B(shadow), "color": C("#9AA9B8"), "transparency": D(80)}}],
          "padding": [{"properties": {"top": D(6), "bottom": D(6), "left": D(8), "right": D(8)}}]}
    vc["title"] = title_obj(title) if title else [{"properties": {"show": B(False)}}]
    return vc


def series_colours(table, column, mapping):
    out = []
    for val, colour in mapping.items():
        out.append({"properties": {"fill": C(colour)}, "selector": {"data": [{"scopeId": {"Comparison": {
            "ComparisonKind": 0, "Left": {"Column": {"Expression": {"SourceRef": {"Entity": table}}, "Property": column}},
            "Right": {"Literal": {"Value": "'" + val + "'"}}}}}]}})
    return out


def not_blank(field):
    """Visual-level filter: hide the (Blank) member of a column."""
    t, c = field.split(".", 1)
    col = {"Column": {"Expression": {"SourceRef": {"Source": "f"}}, "Property": c}}
    return {"name": uuid.uuid4().hex[:20],
            "expression": {"Column": {"Expression": {"SourceRef": {"Entity": t}}, "Property": c}},
            "filter": {"Version": 2, "From": [{"Name": "f", "Entity": t, "Type": 0}],
                       "Where": [{"Condition": {"Not": {"Expression": {"In": {"Expressions": [col],
                                                                               "Values": [[{"Literal": {"Value": "null"}}]]}}}}}]},
            "type": "Categorical", "howCreated": 1}


def is_true(field):
    t, c = field.split(".", 1)
    col = {"Column": {"Expression": {"SourceRef": {"Source": "f"}}, "Property": c}}
    return {"name": uuid.uuid4().hex[:20],
            "expression": {"Column": {"Expression": {"SourceRef": {"Entity": t}}, "Property": c}},
            "filter": {"Version": 2, "From": [{"Name": "f", "Entity": t, "Type": 0}],
                       "Where": [{"Condition": {"In": {"Expressions": [col], "Values": [[{"Literal": {"Value": "true"}}]]}}}]},
            "type": "Categorical", "howCreated": 1}


def measure_colour(table, measure, ref):
    return {"solid": {"color": {"expr": {"Measure": {"Expression": {"SourceRef": {"Entity": table}}, "Property": measure}}}}}


class Page:
    def __init__(self, name, title, subtitle, height=720, fit_width=False):
        self.name, self.title, self.subtitle = name, title, subtitle
        self.height, self.fit_width = height, fit_width
        self.visuals, self.z = [], 1000
        self.header()

    def add(self, vtype, x, y, w, h, single, vc, filters=None):
        self.z += 1000
        cfg = {"name": uuid.uuid4().hex[:20],
               "layouts": [{"id": 0, "position": {"x": x, "y": y, "z": self.z, "width": w, "height": h,
                                                  "tabOrder": self.z}}],
               "singleVisual": {"visualType": vtype, "drillFilterOtherVisuals": True, **single, "vcObjects": vc}}
        self.visuals.append({"x": x, "y": y, "z": self.z, "width": w, "height": h,
                             "config": json.dumps(cfg), "filters": json.dumps(filters or [])})

    # ---- building blocks ----
    def header(self):
        paras = [{"textRuns": [{"value": self.title, "textStyle": {"fontFamily": "Segoe UI Semibold",
                                                                     "fontSize": "20pt", "color": "#FFFFFF"}}]},
                 {"textRuns": [{"value": self.subtitle, "textStyle": {"fontFamily": "Segoe UI", "fontSize": "10pt",
                                                                        "color": SUB}}]}]
        vc = {"background": [{"properties": {"show": B(True), "color": C(NAVY), "transparency": D(0)}}],
              "title": [{"properties": {"show": B(False)}}], "border": [{"properties": {"show": B(False)}}],
              "padding": [{"properties": {"top": D(6), "left": D(20)}}]}
        self.add("textbox", 0, 0, 1280, 70, {"objects": {"general": [{"properties": {"paragraphs": paras}}]}}, vc)
        # accent stripe
        self.add("textbox", 0, 70, 1280, 4, {"objects": {"general": [{"properties": {"paragraphs": [
            {"textRuns": [{"value": " "}]}]}}]}},
                 {"background": [{"properties": {"show": B(True), "color": C(TEAL), "transparency": D(0)}}],
                  "title": [{"properties": {"show": B(False)}}], "border": [{"properties": {"show": B(False)}}]})

    def asof(self, field="RefreshInfo.Data As Of"):
        single = {"projections": {"Values": [{"queryRef": field}]}, "prototypeQuery": query([field]),
                  "objects": {"labels": [{"properties": {"color": C(SUB), "fontSize": D(9),
                                                         "fontFamily": S("Segoe UI")}}],
                              "categoryLabels": [{"properties": {"show": B(False)}}]}}
        vc = {"background": [{"properties": {"show": B(False)}}], "title": [{"properties": {"show": B(False)}}],
              "border": [{"properties": {"show": B(False)}}]}
        self.add("card", 760, 18, 505, 40, single, vc)

    def slicer(self, x, y, w, field, label, mode="Dropdown", single=False, h=58, sync=None):
        objs = {"data": [{"properties": {"mode": S(mode)}}],
                "header": [{"properties": {"show": B(True), "text": S(label), "fontColor": C(MUTED),
                                           "textSize": D(9), "fontFamily": S("Segoe UI Semibold")}}],
                "items": [{"properties": {"textSize": D(9), "fontColor": C(INK)}}],
                "selection": [{"properties": {"selectAllCheckboxEnabled": B(not single),
                                              "singleSelect": B(single)}}]}
        if mode == "Between":
            objs["date"] = [{"properties": {"textSize": D(9)}}]
            objs["slider"] = [{"properties": {"color": C(TEAL)}}]
        single_v = {"projections": {"Values": [{"queryRef": field, "active": True}]},
                    "prototypeQuery": query([field]), "objects": objs}
        if sync:
            single_v["syncGroup"] = {"groupName": sync, "fieldChanges": True, "filterChanges": True}
        vc = frame(None, radius=8, shadow=False)
        vc["padding"] = [{"properties": {"top": D(2), "bottom": D(2), "left": D(6), "right": D(6)}}]
        self.add("slicer", x, y, w, h, single_v, vc)

    def slicers(self, specs, y=84):
        """specs: list of (field, label[, mode/single/sync dict]). Fills the row evenly."""
        gap, x0, total = 8, 16, 1248
        n = len(specs)
        w = (total - gap * (n - 1)) / n
        for i, s in enumerate(specs):
            opts = s[2] if len(s) > 2 else {}
            self.slicer(round(x0 + i * (w + gap)), y, round(w), s[0], s[1], **opts)

    def card(self, x, y, w, h, field, label, colour=NAVY2, size=20, units=0):
        single = {"projections": {"Values": [{"queryRef": field}]}, "prototypeQuery": query([field]),
                  "objects": {"labels": [{"properties": {"color": C(colour), "fontSize": D(size),
                                                         "fontFamily": S("Segoe UI Semibold"),
                                                         "labelDisplayUnits": D(units)}}],
                              "categoryLabels": [{"properties": {"show": B(False)}}]}}
        vc = frame(None)
        vc["title"] = [{"properties": {"show": B(True), "text": S(label), "fontColor": C(MUTED), "fontSize": D(9),
                                       "fontFamily": S("Segoe UI"), "alignment": S("left")}}]
        # coloured accent on the left via border colour
        vc["border"] = [{"properties": {"show": B(True), "color": C(BORDER), "radius": D(10)}}]
        self.add("card", x, y, w, h, single, vc)

    def cards(self, specs, y=150, h=82, units=0):
        gap, x0, total = 10, 16, 1248
        n = len(specs)
        w = (total - gap * (n - 1)) / n
        if self.name.startswith("DE:"):
            units = 1  # exact row counts on the engineering pages
        for i, s in enumerate(specs):
            colour = s[2] if len(s) > 2 else NAVY2
            self.card(round(x0 + i * (w + gap)), y, round(w), h, s[0], s[1], colour, units=units)

    def chart(self, vtype, x, y, w, h, title, category=None, values=(), series=None, colours=None,
              legend=True, labels=False, order=None, y2=(), extra_objs=None, label_units=0, legend_pos="Top"):
        fields = ([category] if category else []) + ([series] if series else []) + list(values) + list(y2)
        proj = {}
        if category:
            proj["Category"] = [{"queryRef": category, "active": True}]
        if series:
            proj["Series"] = [{"queryRef": series}]
        if values:
            proj["Y"] = [{"queryRef": v} for v in values]
        if y2:
            proj["Y2"] = [{"queryRef": v} for v in y2]
        objs = {
            "legend": [{"properties": {"show": B(legend), "position": S(legend_pos), "fontSize": D(9),
                                       "labelColor": C(MUTED)}}],
            "categoryAxis": [{"properties": {"fontSize": D(9), "labelColor": C(MUTED), "showAxisTitle": B(False),
                                             "gridlineShow": B(False)}}],
            "valueAxis": [{"properties": {"fontSize": D(9), "labelColor": C(MUTED), "showAxisTitle": B(False),
                                          "gridlineColor": C(GRID), "gridlineThickness": D(1)}}],
            "labels": [{"properties": {"show": B(labels), "fontSize": D(8), "color": C(INK),
                                       "labelDisplayUnits": D(label_units) if label_units else D(0)}}],
        }
        dp = []
        if colours:
            if isinstance(colours, dict) and series:
                t, c = series.split(".", 1)
                dp = series_colours(t, c, colours)
            elif isinstance(colours, dict) and category and vtype in ("donutChart", "pieChart"):
                t, c = category.split(".", 1)
                dp = series_colours(t, c, colours)
            elif isinstance(colours, dict):
                t, c = category.split(".", 1)
                dp = series_colours(t, c, colours)
            else:
                dp = [{"properties": {"fill": C(col)}, "selector": {"metadata": v}}
                      for v, col in zip(list(values) + list(y2), colours)]
        if dp:
            objs["dataPoint"] = dp
        if vtype == "lineChart" or vtype == "lineClusteredColumnComboChart":
            objs["lineStyles"] = [{"properties": {"strokeWidth": D(2), "showMarker": B(True), "markerSize": D(4)}}]
        if vtype in ("donutChart", "pieChart"):
            objs.pop("categoryAxis"), objs.pop("valueAxis")
            objs["labels"] = [{"properties": {"show": B(True), "labelStyle": S("Category, percent of total"),
                                              "fontSize": D(8), "color": C(INK)}}]
        if extra_objs:
            objs.update(extra_objs)
        single = {"projections": proj, "prototypeQuery": query(fields, order), "objects": objs}
        flt = [not_blank(f) for f in (category, series) if f and f.split(".")[0] in ("Warehouse", "Carrier")]
        self.add(vtype, x, y, w, h, single, frame(title), flt)

    def table(self, x, y, w, h, title, columns, order=None, colour_rules=(), font=9, filters=None):
        objs = {"grid": [{"properties": {"gridVertical": B(False), "rowPadding": D(3), "textSize": D(font),
                                         "gridHorizontalColor": C(GRID)}}],
                "columnHeaders": [{"properties": {"fontColor": C("#FFFFFF"), "backColor": C(NAVY2),
                                                  "fontSize": D(font), "wordWrap": B(True),
                                                  "fontFamily": S("Segoe UI Semibold")}}],
                "values": [{"properties": {"fontSize": D(font), "fontColor": C(INK), "backColor": C(WHITE),
                                           "backColorSecondary": C("#F6F8FB")}}]}
        for col, (mt, mm) in colour_rules:
            objs["values"].append({"properties": {"backColor": measure_colour(mt, mm, None)},
                                   "selector": {"data": [{"dataViewWildcard": {"matchingOption": 1}}],
                                                "metadata": col}})
        single = {"projections": {"Values": [{"queryRef": c} for c in columns]},
                  "prototypeQuery": query(columns, order), "objects": objs}
        self.add("tableEx", x, y, w, h, single, frame(title), filters)

    def heatmap(self, x, y, w, h, title, rows, cols, value, colour, show_values=True, font=8):
        mt, mm = colour
        val_props = {"backColor": measure_colour(mt, mm, None)}
        if not show_values:
            val_props["fontColor"] = measure_colour(mt, mm, None)
        objs = {"grid": [{"properties": {"gridVertical": B(True), "gridVerticalColor": C(WHITE),
                                         "gridHorizontal": B(True), "gridHorizontalColor": C(WHITE),
                                         "gridVerticalWeight": D(2), "gridHorizontalWeight": D(2),
                                         "rowPadding": D(2), "textSize": D(font)}}],
                "columnHeaders": [{"properties": {"fontColor": C("#FFFFFF"), "backColor": C(NAVY2),
                                                  "fontSize": D(font), "fontFamily": S("Segoe UI Semibold"),
                                                  "alignment": S("Center"), "wordWrap": B(True)}}],
                "rowHeaders": [{"properties": {"fontSize": D(font), "fontColor": C(INK), "wordWrap": B(False)}}],
                "values": [{"properties": {"fontSize": D(font), "fontColor": C(INK)}},
                           {"properties": val_props,
                            "selector": {"data": [{"dataViewWildcard": {"matchingOption": 1}}], "metadata": value}}],
                "subTotals": [{"properties": {"rowSubtotals": B(False), "columnSubtotals": B(False)}}]}
        single = {"projections": {"Rows": [{"queryRef": rows, "active": True}],
                                  "Columns": [{"queryRef": cols, "active": True}],
                                  "Values": [{"queryRef": value}]},
                  "prototypeQuery": query([rows, cols, value]), "objects": objs}
        self.add("pivotTable", x, y, w, h, single, frame(title))

    def matrix(self, x, y, w, h, title, rows, values, cols=None, colour_rules=(), order=None):
        objs = {"grid": [{"properties": {"gridVertical": B(False), "rowPadding": D(3), "textSize": D(9),
                                         "gridHorizontalColor": C(GRID)}}],
                "columnHeaders": [{"properties": {"fontColor": C("#FFFFFF"), "backColor": C(NAVY2),
                                                  "fontSize": D(9), "fontFamily": S("Segoe UI Semibold"),
                                                  "wordWrap": B(True)}}],
                "rowHeaders": [{"properties": {"fontSize": D(9), "fontColor": C(INK)}}],
                "values": [{"properties": {"fontSize": D(9), "fontColor": C(INK)}}],
                "subTotals": [{"properties": {"rowSubtotals": B(True), "columnSubtotals": B(False)}}]}
        for vref, (mt, mm) in colour_rules:
            objs["values"].append({"properties": {"backColor": measure_colour(mt, mm, None)},
                                   "selector": {"data": [{"dataViewWildcard": {"matchingOption": 1}}],
                                                "metadata": vref}})
        proj = {"Rows": [{"queryRef": rows, "active": True}], "Values": [{"queryRef": v} for v in values]}
        fields = [rows] + ([cols] if cols else []) + list(values)
        if cols:
            proj["Columns"] = [{"queryRef": cols, "active": True}]
        single = {"projections": proj, "prototypeQuery": query(fields, order), "objects": objs}
        self.add("pivotTable", x, y, w, h, single, frame(title))

    def note(self, x, y, w, h, text, colour=MUTED, size="9pt", bg=None):
        vc = {"background": [{"properties": {"show": B(bg is not None), "color": C(bg or WHITE), "transparency": D(0)}}],
              "title": [{"properties": {"show": B(False)}}],
              "border": [{"properties": {"show": B(bg is not None), "color": C(BORDER), "radius": D(10)}}]}
        self.add("textbox", x, y, w, h, {"objects": {"general": [{"properties": {"paragraphs": [
            {"textRuns": [{"value": text, "textStyle": {"fontFamily": "Segoe UI", "fontSize": size,
                                                         "color": colour}}]}]}}]}}, vc)

    def section(self, i):
        cfg = {"objects": {"background": [{"properties": {"color": C(BG), "transparency": D(0)}}],
                           "outspace": [{"properties": {"color": C(BG)}}]}}
        return {"name": f"ReportSection{i:02d}{re.sub('[^a-z]', '', self.name.lower())[:20]}",
                "displayName": self.name, "filters": "[]", "ordinal": i, "visualContainers": self.visuals,
                "config": json.dumps(cfg), "displayOption": 2 if self.fit_width else 1,
                "width": 1280, "height": self.height}


# --------------------------------------------------------------------------------------
# Pages
# --------------------------------------------------------------------------------------
DATE = ("Calendar.Date", "Date range", {"mode": "Between"})
REGION = ("Warehouse.Region", "Region", {"sync": "Region"})
WAREHOUSE = ("Warehouse.WarehouseName", "Warehouse", {"sync": "Warehouse"})
CARRIER = ("Carrier.CarrierName", "Carrier", {"sync": "Carrier"})
MODE = ("Carrier.TransportMode", "Transport mode", {"sync": "Mode"})


def build_pages():
    pages = []

    # 1 ---------------------------------------------------------------- overview
    p = Page("Cold Chain Overview", "Cold Chain Performance: Overview",
             "Phase 3 traceability & IoT telemetry mart: excursions, value at risk, carrier OTIF and lot status at a glance")
    p.asof()
    p.slicers([DATE, REGION, WAREHOUSE, CARRIER, ("Excursions.Severity", "Excursion severity"),
               ("Excursions.Location", "Location")])
    p.cards([("Excursions.Excursions", "Excursions detected", NAVY2),
             ("Excursions.Critical Excursions", "Critical excursions", RED),
             ("Excursions.Value at Risk (USD)", "Value at risk (USD)", ORANGE),
             ("ZoneDaily.Zone % Time Out of Range", "Zone time out of range", BLUE),
             ("Shipments.OTIF %", "Carrier OTIF %", TEAL),
             ("Lots.Lots Needing QA Review", "Lots needing QA review", PURPLE)])
    p.chart("columnChart", 16, 242, 620, 228, "Excursions per month by severity",
            "Calendar.MonthStart", ["Excursions.Excursions"], series="Excursions.Severity",
            colours=SEVERITY_COLOURS)
    p.chart("donutChart", 644, 242, 300, 228, "Lot cold chain status", "Lots.ColdChainStatus",
            ["Lots.Lots Traced"], colours=STATUS_COLOURS, legend=False)
    p.chart("clusteredBarChart", 952, 242, 312, 228, "Excursions by type and location",
            "Excursions.ExcursionType", ["Excursions.Excursions"], series="Excursions.Location",
            colours={"Warehouse zone": BLUE, "In transit": AMBER}, labels=True,
            order=("Excursions.Excursions", "desc"))
    p.chart("clusteredBarChart", 16, 478, 400, 230, "Value at risk by region (USD)", "Warehouse.Region",
            ["Excursions.Value at Risk (USD)"], colours=[ORANGE], legend=False, labels=True,
            order=("Excursions.Value at Risk (USD)", "desc"), label_units=1000)
    p.chart("lineChart", 424, 478, 420, 230, "Carrier OTIF % by quarter (target 95%)", "Calendar.YearQuarter",
            ["Shipments.OTIF %", "Shipments.OTIF Target"], colours=[TEAL, RED])
    p.chart("hundredPercentStackedBarChart", 852, 478, 412, 230, "Lot status mix by warehouse",
            "Warehouse.WarehouseName", ["Lots.Lots Traced"], series="Lots.ColdChainStatus",
            colours=STATUS_COLOURS)
    pages.append(p)

    # 2 ---------------------------------------------------------------- live monitor
    p = Page("Live Excursion Monitor", "Live Temperature & Excursion Monitor",
             "Last 48 hours of sensor time for every active zone and truck logger, open alerts and logger health (micro-batch every minute)",
             height=940, fit_width=True)
    p.asof("LiveRefreshInfo.Live As Of")
    p.slicers([("DeviceStatus.Asset", "Asset type"), REGION, WAREHOUSE, CARRIER,
               ("DeviceStatus.ConnectionStatus", "Logger connection"), ("DeviceStatus.CurrentStatus", "Current status")])
    p.cards([("DeviceStatus.Loggers Reporting", "Loggers reporting now", TEAL),
             ("DeviceStatus.Loggers Not In Range", "Loggers not in range", RED),
             ("DeviceStatus.Open Excursions (Live)", "Open excursions", ORANGE),
             ("OpenAlerts.Open Alerts", "Alerts needing action", NAVY2),
             ("OpenAlerts.Critical Open Alerts", "Critical alerts", RED),
             ("OpenAlerts.Avg Alert Latency (s)", "Avg alert latency (s)", BLUE),
             ("DeviceStatus.Value On Board Reporting (USD)", "Value on reporting loggers", PURPLE)])
    p.heatmap(16, 242, 1248, 400,
              "Live heatmap, last 48 h (green = in range, purple = shock, cyan = humidity, red = temperature excursion; hover for max temp)",
              "LiveHeatmap.AssetLabel", "LiveHeatmap.Hour", "LiveHeatmap.Live Max Temp (C)",
              ("LiveHeatmap", "Live Cell Colour"), show_values=False, font=7)
    p.table(16, 650, 700, 274, "Open alerts (newest first)",
            ["OpenAlerts.raised_at", "OpenAlerts.severity", "OpenAlerts.excursion_type", "OpenAlerts.asset_id",
             "OpenAlerts.warehouse_id", "OpenAlerts.peak_value", "OpenAlerts.allowed_range",
             "OpenAlerts.value_at_risk_usd", "OpenAlerts.action_required", "OpenAlerts.status"],
            order=("OpenAlerts.raised_at", "desc"),
            colour_rules=[("OpenAlerts.severity", ("OpenAlerts", "Alert Severity Colour"))], font=8)
    p.table(724, 650, 540, 274, "Logger status",
            ["DeviceStatus.DeviceID", "DeviceStatus.Asset", "DeviceStatus.ConnectionStatus",
             "DeviceStatus.TemperatureC", "DeviceStatus.AllowedRange", "DeviceStatus.ShockG",
             "DeviceStatus.BatteryLevelPct", "DeviceStatus.MinutesSinceLastReading", "DeviceStatus.CurrentStatus"],
            order=("DeviceStatus.MinutesSinceLastReading", "asc"),
            colour_rules=[("DeviceStatus.CurrentStatus", ("DeviceStatus", "Device Status Colour"))], font=8)
    pages.append(p)

    # 3 ---------------------------------------------------------------- zone heatmap (history)
    p = Page("Zone Heatmap (History)", "Warehouse Zone Excursion Heatmap",
             "Share of monitored time each storage zone spent outside its temperature range (or humidity limit), month by month",
             height=780, fit_width=True)
    p.asof()
    p.slicers([DATE, REGION, WAREHOUSE, ("Zone.ZoneType", "Zone type"), ("Zone.ZoneLabel", "Zone"),
               ("HeatMetric.Metric", "Heatmap measure", {"single": True, "mode": "Basic"})])
    p.cards([("ZoneDaily.Zones Monitored", "Zones monitored", NAVY2),
             ("ZoneDaily.Zone % Time Out of Range", "Time out of temp range", RED),
             ("ZoneDaily.Zone Hours Out of Range", "Hours out of temp range", ORANGE),
             ("ZoneDaily.Zone % Humidity Out of Range", "Time over humidity limit", CYAN),
             ("ZoneDaily.Zone Excursion Days", "Zone-days with an excursion", AMBER),
             ("ZoneDaily.Zone MKT (C)", "Mean kinetic temp (C)", BLUE),
             ("ZoneDaily.Zone Degree-Minutes", "Degree-minutes out of range", PURPLE)])
    p.heatmap(16, 242, 1248, 330, "Zone x month heatmap: % of monitored time out of range (scroll right for later months)",
              "Zone.ZoneLabel", "Calendar.Month", "ZoneDaily.Zone Heat Value", ("ZoneDaily", "Zone Heat Colour"),
              show_values=True, font=7)
    p.chart("lineChart", 16, 580, 620, 186, "Monthly mean kinetic temperature (C): cold vs ambient zones",
            "Calendar.MonthStart", ["ZoneDaily.Zone MKT (C)"], series="Zone.ZoneType", colours=ZONE_COLOURS)
    p.chart("clusteredBarChart", 644, 580, 300, 186, "Hours out of range by region", "Warehouse.Region",
            ["ZoneDaily.Zone Hours Out of Range", "ZoneDaily.Zone Humidity Hours Out of Range"],
            colours=[RED, CYAN], order=("ZoneDaily.Zone Hours Out of Range", "desc"))
    p.note(952, 580, 312, 186,
           "How to read it: each cell is the % of monitored minutes the zone's logger was outside the limits of the "
           "medicines stored there that month. Green = 0%, yellow < 0.5%, orange < 5%, red >= 5%. Use 'Heatmap "
           "measure' to switch between temperature and humidity. MKT is combined correctly over any period, never averaged. "
           "Watch WH004-AMB-02 in Feb 2026: the simulated cooling failure (peak 29.1 C vs 25 C).",
           colour=INK, bg=WHITE)
    pages.append(p)

    # 4 ---------------------------------------------------------------- zone heatmap hour of day
    p = Page("Zone Heatmap (Hour of Day)", "Zone Heatmap by Hour of Day (last 90 days)",
             "Which zones drift out of range at which time of day: door openings, defrost cycles and shift changes show up here",
             height=780, fit_width=True)
    p.asof()
    p.slicers([DATE, REGION, WAREHOUSE, ("Zone.ZoneType", "Zone type"), ("ZoneHourly.DayName", "Day of week"),
               ("HeatMetric.Metric", "Heatmap measure", {"single": True, "mode": "Basic"})])
    p.cards([("ZoneHourly.Hourly % Time Out of Range", "Time out of temp range", RED),
             ("ZoneHourly.Hourly Hours Out of Range", "Hours out of temp range", ORANGE),
             ("ZoneHourly.Hourly % Humidity Out of Range", "Time over humidity limit", CYAN),
             ("ZoneHourly.Hourly MKT (C)", "Mean kinetic temp (C)", BLUE),
             ("ZoneHourly.Hourly Avg Humidity (%)", "Avg relative humidity (%)", TEAL),
             ("ZoneHourly.Hourly Door Opens", "Door-open readings", PURPLE)])
    p.heatmap(16, 242, 1248, 330, "Zone x hour-of-day heatmap: % of monitored time out of range (UTC)",
              "Zone.ZoneLabel", "ZoneHourly.HourLabel", "ZoneHourly.Hourly Heat Value",
              ("ZoneHourly", "Hourly Heat Colour"), show_values=True, font=7)
    p.chart("clusteredColumnChart", 16, 580, 410, 186, "Hours out of range by part of day", "ZoneHourly.DayPart",
            ["ZoneHourly.Hourly Hours Out of Range", "ZoneHourly.Hourly Humidity Hours Out of Range"],
            colours=[RED, CYAN], labels=True)
    p.chart("lineChart", 434, 580, 830, 186, "Average temperature by hour of day (C): cold vs ambient zones",
            "ZoneHourly.HourLabel", ["ZoneHourly.Hourly Avg Temp (C)"], series="Zone.ZoneType", colours=ZONE_COLOURS)
    pages.append(p)

    # 5 ---------------------------------------------------------------- in transit
    p = Page("In-Transit Heatmap", "In-Transit Vehicle Heatmap",
             "Truck and air-freight loggers: temperature exposure across the trip and shock events by lane and hour of day",
             height=780, fit_width=True)
    p.asof()
    p.slicers([DATE, CARRIER, MODE, ("TransitHourly.Lane", "Lane (plant -> warehouse)"),
               ("TransitHourly.ColdChainCargo", "Cargo type"), REGION])
    p.cards([("TransitHourly.Trips Monitored", "Trips monitored", NAVY2),
             ("TransitHourly.Transit Hours Monitored", "Trip hours monitored", BLUE),
             ("TransitHourly.Transit % Time Out of Range", "Time out of temp range", RED),
             ("TransitHourly.Transit Shock Alerts", "Shock alerts (> 2.5 g)", PURPLE),
             ("TransitHourly.Shock Alerts per 1000 Trip Hours", "Shocks per 1,000 trip hours", ORANGE),
             ("TransitHourly.Transit Door Opens", "Door-open readings", AMBER),
             ("TransitHourly.Transit Avg Temp (C)", "Avg cargo temp (C)", TEAL)])
    p.heatmap(16, 242, 1248, 200, "Carrier x hours into the trip: % of time out of the cargo's temperature range",
              "Carrier.CarrierName", "TransitHourly.TripWindow", "TransitHourly.Transit % Time Out of Range",
              ("TransitHourly", "Transit Temp Colour"), show_values=True, font=8)
    p.heatmap(16, 450, 820, 316, "Shock alerts by lane and hour of day (UTC)", "TransitHourly.Lane",
              "TransitHourly.HourLabel", "TransitHourly.Transit Shock Alerts", ("TransitHourly", "Shock Colour"),
              show_values=True, font=7)
    p.chart("clusteredBarChart", 844, 450, 420, 316, "Shocks per 1,000 trip hours by carrier", "Carrier.CarrierName",
            ["TransitHourly.Shock Alerts per 1000 Trip Hours"], colours=CARRIER_COLOURS, legend=False, labels=True,
            order=("TransitHourly.Shock Alerts per 1000 Trip Hours", "desc"))
    pages.append(p)

    # 6 ---------------------------------------------------------------- excursion events
    p = Page("Excursions & Value at Risk", "Excursion Events & Value at Risk",
             "Every continuous excursion with its severity, the packs and stock value exposed and the QA action it triggers")
    p.asof()
    p.slicers([DATE, REGION, CARRIER, ("Excursions.Severity", "Severity"), ("Excursions.ExcursionType", "Excursion type"),
               ("Excursions.ZoneType", "Where"), ("Excursions.Status", "Ongoing / ended")])
    p.cards([("Excursions.Excursions", "Excursions", NAVY2),
             ("Excursions.Critical Excursions", "Critical", RED),
             ("Excursions.Major Excursions", "Major", ORANGE),
             ("Excursions.Ongoing Excursions", "Still ongoing", AMBER),
             ("Excursions.Packs at Risk", "Packs at risk", PURPLE),
             ("Excursions.Value at Risk (USD)", "Value at risk (USD)", RED),
             ("Excursions.Avg Excursion Duration (h)", "Avg duration (h)", BLUE)])
    p.chart("barChart", 16, 242, 410, 222, "Excursions by type and severity", "Excursions.ExcursionType",
            ["Excursions.Excursions"], series="Excursions.Severity", colours=SEVERITY_COLOURS)
    p.chart("columnChart", 434, 242, 420, 222, "Excursions by start hour (UTC)", "Excursions.StartHour",
            ["Excursions.Excursions"], series="Excursions.Severity", colours=SEVERITY_COLOURS, legend=False)
    p.chart("clusteredColumnChart", 862, 242, 402, 222, "Value at risk by warehouse (USD)", "Warehouse.WarehouseName",
            ["Excursions.Value at Risk (USD)"], colours=[ORANGE], legend=False, labels=True, label_units=1000,
            order=("Excursions.Value at Risk (USD)", "desc"))
    p.table(16, 472, 1248, 236, "Excursion log (highest value at risk first)",
            ["Excursions.StartUTC", "Excursions.Severity", "Excursions.ExcursionType", "Excursions.Location",
             "Excursions.Region", "Excursions.Asset", "Excursions.CarrierName", "Excursions.PeakValue",
             "Excursions.AllowedMin", "Excursions.AllowedMax", "Excursions.DurationHours", "Excursions.PacksAtRisk",
             "Excursions.ValueAtRiskUSD", "Excursions.ActionRequired"],
            order=("Excursions.ValueAtRiskUSD", "desc"),
            colour_rules=[("Excursions.Severity", ("Excursions", "Severity Colour"))], font=8)
    pages.append(p)

    # 7 ---------------------------------------------------------------- carrier OTIF
    p = Page("Carrier OTIF & Freight Cost", "Carrier OTIF Delivery Performance & Freight Cost Efficiency",
             "On-time in-full per shipment, what each carrier costs per pack and per pack-mile, and how hard they handle the cargo")
    p.asof()
    p.slicers([DATE, CARRIER, MODE, REGION, ("Shipments.Lane", "Lane"), ("Shipments.ColdChainCargo", "Cargo type")])
    p.cards([("Shipments.Shipments", "Shipments", NAVY2),
             ("Shipments.OTIF %", "OTIF %", TEAL),
             ("Shipments.On-time %", "On-time %", BLUE),
             ("Shipments.In-full %", "In-full %", CYAN),
             ("Shipments.Freight Cost (USD)", "Freight cost (USD)", ORANGE),
             ("Shipments.Freight per Pack (USD)", "Freight per pack", AMBER),
             ("Shipments.Cost per 1000 Pack-Miles (USD)", "Cost / 1,000 pack-miles", PURPLE),
             ("Shipments.Shocks per 100 Shipments", "Shocks / 100 shipments", RED)])
    p.chart("lineChart", 16, 242, 620, 228, "OTIF % by quarter and carrier", "Calendar.YearQuarter",
            ["Shipments.OTIF %"], series="Carrier.CarrierName", colours=CARRIER_COLOURS)
    p.chart("lineClusteredColumnComboChart", 644, 242, 620, 228,
            "Freight per pack (columns) vs OTIF % (line) by carrier", "Carrier.CarrierName",
            ["Shipments.Freight per Pack (USD)"], y2=["Shipments.OTIF %"], colours=[BLUE, TEAL], labels=True,
            order=("Shipments.Freight per Pack (USD)", "desc"))
    p.matrix(16, 478, 760, 230, "Lane scorecard: OTIF % (coloured), shipments and cost per pack",
             "Shipments.Lane", ["Shipments.Shipments", "Shipments.OTIF %", "Shipments.Avg Delay (days)",
                                "Shipments.Freight per Pack (USD)", "Shipments.Cost per 1000 Pack-Miles (USD)",
                                "Shipments.Shocks per 100 Shipments"],
             colour_rules=[("Shipments.OTIF %", ("Shipments", "OTIF Colour"))], order=("Shipments.OTIF %", "asc"))
    p.chart("clusteredBarChart", 784, 478, 480, 230, "Why deliveries missed OTIF (main exception)",
            "Shipments.MainException", ["Shipments.Shipments"], colours=[ORANGE], legend=False, labels=True,
            order=("Shipments.Shipments", "desc"))
    pages.append(p)

    # 8 ---------------------------------------------------------------- traceability
    p = Page("Lot Traceability", "End-to-End Lot Traceability",
             "Every warehouse lot traced batch -> plant -> carrier -> truck -> storage zone, with its cold chain status at each step")
    p.asof()
    p.slicers([("Calendar.Date", "Stocked between", {"mode": "Between"}), REGION, WAREHOUSE, CARRIER,
               ("Lots.ColdChainStatus", "Cold chain status"), ("Lots.ProductType", "Product type"),
               ("Lots.TherapeuticClass", "Therapeutic class")])
    p.cards([("Lots.Lots Traced", "Lots traced", NAVY2),
             ("Lots.Lots Intact %", "Lots intact", GREEN),
             ("Lots.Lots Needing QA Review", "Lots needing QA review", ORANGE),
             ("Lots.Lots in Quarantine Review", "In quarantine review", RED),
             ("Lots.Value Under Review (USD)", "Value under review (USD)", RED),
             ("Lots.Packs Expired", "Packs expired", PURPLE),
             ("Lots.Avg Release-to-Stock (days)", "Release -> stock (days)", BLUE)])
    p.chart("barChart", 16, 242, 520, 222, "Lot status by carrier that delivered it", "Carrier.CarrierName",
            ["Lots.Lots Traced"], series="Lots.ColdChainStatus", colours=STATUS_COLOURS)
    p.chart("clusteredBarChart", 544, 242, 360, 222, "Value under review by medicine (top)", "Lots.MedName",
            ["Lots.Value Under Review (USD)"], colours=[RED], legend=False, labels=True, label_units=1000,
            order=("Lots.Value Under Review (USD)", "desc"))
    p.chart("donutChart", 912, 242, 352, 222, "Lots by product type", "Lots.ProductType", ["Lots.Lots Traced"],
            colours={"Cold chain (2-8 C)": BLUE, "Ambient (15-25 C)": AMBER}, legend=False)
    p.table(16, 472, 1248, 236, "Lot journey (lots needing review first)",
            ["Lots.WarehouseLotID", "Lots.MedName", "Lots.ProductionBatchID", "Lots.PlantName", "Lots.ShipmentID",
             "Lots.CarrierName", "Lots.DispatchDate", "Lots.WarehouseName", "Lots.StorageZoneID", "Lots.TransitMKTC",
             "Lots.TransitMaxShockG", "Lots.StorageMinutesOutOfRange", "Lots.ExcursionCount", "Lots.ColdChainStatus",
             "Lots.ValueUnderReviewUSD"],
            order=("Lots.ValueUnderReviewUSD", "desc"),
            colour_rules=[("Lots.ColdChainStatus", ("Lots", "Lot Status Colour"))], font=8)
    pages.append(p)

    # 9 ---------------------------------------------------------------- DE streaming
    p = Page("DE: Streaming Ingestion", "DE Dashboard: Streaming Ingestion",
             "IoT micro-batches from the stream producer into Postgres staging and on to the DuckDB mart: throughput, latency, bad rows")
    p.asof()
    p.slicers([("StreamBatchLog.Refresh", "Refresh"), ("StreamBatchLog.BatchType", "Batch type"),
               ("StreamBatchLog.status", "Status")])
    p.cards([("StreamBatchLog.Micro-batches", "Micro-batches", NAVY2),
             ("StreamBatchLog.Stream Rows Received", "Events received", BLUE),
             ("StreamBatchLog.Stream Throughput (events/s)", "Throughput (events/s)", TEAL),
             ("StreamBatchLog.Avg Staging Latency (s)", "Avg latency to staging (s)", CYAN),
             ("StreamBatchLog.Avg End-to-End Latency to Mart (s)", "Avg latency to mart (s)", PURPLE),
             ("StreamBatchLog.Malformed Rows", "Malformed rows dropped", RED),
             ("StreamBatchLog.Duplicate Rows", "Duplicates dropped", ORANGE),
             ("StreamBatchLog.Stream Success Rate %", "Batch success rate", GREEN)])
    p.chart("lineChart", 16, 242, 820, 228, "Stream throughput (events per second) per micro-batch",
            "StreamBatchLog.BatchSeq", ["StreamBatchLog.Stream Throughput (events/s)"], colours=[TEAL], legend=False,
            extra_objs={"categoryAxis": [{"properties": {"fontSize": D(9), "labelColor": C(MUTED),
                                                         "showAxisTitle": B(True), "axisType": S("Scalar"),
                                                         "gridlineShow": B(False)}}]})
    p.chart("clusteredBarChart", 844, 242, 420, 228, "Rows rejected by reason (all sources)", "RejectedRows.reason",
            ["RejectedRows.Rejected Rows (by reason)"], colours=[RED], legend=False, labels=True,
            order=("RejectedRows.Rejected Rows (by reason)", "desc"))
    p.chart("lineChart", 16, 478, 620, 230, "End-to-end latency per micro-batch (s): to staging vs to mart",
            "StreamBatchLog.BatchSeq", ["StreamBatchLog.Avg Staging Latency (s)",
                                        "StreamBatchLog.Avg End-to-End Latency to Mart (s)"],
            colours=[CYAN, PURPLE])
    p.chart("columnChart", 644, 478, 620, 230, "Malformed and duplicate rows per micro-batch",
            "StreamBatchLog.BatchSeq", ["StreamBatchLog.Malformed Rows", "StreamBatchLog.Duplicate Rows"],
            colours=[RED, ORANGE])
    pages.append(p)

    # 10 --------------------------------------------------------------- DE batch
    p = Page("DE: Batch Ingestion", "DE Dashboard: Batch Ingestion",
             "File watcher loads of the 01-04 extracts into Postgres staging, per file and per refresh")
    p.asof()
    p.slicers([("LoadLog.Refresh", "Refresh"), ("LoadLog.SourceFile", "Source file"), ("LoadLog.status", "Status")])
    p.cards([("LoadLog.Files Loaded", "Files loaded", NAVY2),
             ("LoadLog.Rows Read", "Rows read", BLUE),
             ("LoadLog.Rows Loaded", "Rows loaded", TEAL),
             ("LoadLog.Rows Rejected", "Rows rejected", RED),
             ("LoadLog.Reject Rate %", "Reject rate", ORANGE),
             ("LoadLog.Batch Success Rate %", "Batch success rate", GREEN),
             ("LoadLog.Avg Load Duration (s)", "Avg load duration (s)", PURPLE)])
    p.chart("clusteredBarChart", 16, 242, 620, 228, "Load duration (s) per source file", "LoadLog.SourceFile",
            ["LoadLog.Load Duration (s)"], series="LoadLog.Refresh",
            colours={"R0 Original (2023-25)": NAVY2, "R1 Jan-Mar 2026": TEAL, "R2 Apr-Jun 2026": AMBER},
            labels=True)
    p.chart("clusteredColumnChart", 644, 242, 620, 228, "Rows loaded per refresh and source file", "LoadLog.Refresh",
            ["LoadLog.Rows Loaded"], series="LoadLog.SourceFile", labels=True)
    p.table(16, 478, 820, 230, "File load log",
            ["LoadLog.started_at", "LoadLog.Refresh", "LoadLog.file_name", "LoadLog.duration_sec", "LoadLog.rows_read",
             "LoadLog.rows_loaded", "LoadLog.rows_rejected", "LoadLog.rows_duplicate", "LoadLog.status"],
            order=("LoadLog.started_at", "asc"), font=8)
    p.chart("clusteredBarChart", 844, 478, 420, 230, "Load speed (rows per second) by source", "LoadLog.SourceFile",
            ["LoadLog.Load Rows per Second"], colours=[TEAL], legend=False, labels=True,
            order=("LoadLog.Load Rows per Second", "desc"))
    pages.append(p)

    # 11 --------------------------------------------------------------- DE storage
    p = Page("DE: Storage & Staging", "DE Dashboard: Storage & Staging",
             "Rows and megabytes in Postgres staging, the DuckDB cold chain mart and the Parquet lake, and the dates they cover")
    p.asof()
    p.slicers([("StorageMetrics.layer", "Layer"), ("StorageMetrics.ObjectKind", "Object kind"), ("StorageMetrics.SourceDomain", "Source domain")])
    p.cards([("StorageMetrics.Staging Rows", "Rows in staging", BLUE),
             ("StorageMetrics.Mart Fact Rows", "Rows in mart facts", TEAL),
             ("StorageMetrics.Lake Rows", "Rows in Parquet lake", PURPLE),
             ("StorageMetrics.Postgres Size (MB)", "Postgres size (MB)", BLUE),
             ("StorageMetrics.DuckDB Size (MB)", "DuckDB size (MB)", TEAL),
             ("StorageMetrics.Lake Size (MB)", "Lake size (MB)", PURPLE),
             ("StorageMetrics.Date Coverage (days)", "Date coverage (days)", ORANGE)])
    p.chart("donutChart", 16, 242, 400, 228, "Rows stored by source domain (latest)", "StorageMetrics.SourceDomain",
            ["StorageMetrics.Rows Stored"], legend=True, colours={
                "01 Master": GREY, "02 Manufacturing": ORANGE, "03 Mfr delivery": TEAL,
                "04 Warehouse": BLUE, "07 IoT sensors": PURPLE},
            extra_objs={"legend": [{"properties": {"show": B(True), "position": S("Right"), "fontSize": D(8),
                                                   "labelColor": C(MUTED)}}]})
    p.chart("clusteredBarChart", 424, 242, 840, 228, "Rows per table (latest capture)", "StorageMetrics.TableKey",
            ["StorageMetrics.Rows Stored"], series="StorageMetrics.layer", colours=LAYER_COLOURS, labels=True,
            order=("StorageMetrics.Rows Stored", "desc"))
    p.chart("clusteredColumnChart", 16, 478, 520, 230, "Footprint (MB) at each capture: grows with every refresh",
            "StorageMetrics.Capture", ["StorageMetrics.Footprint at Capture (MB)"], series="StorageMetrics.layer",
            colours=LAYER_COLOURS, labels=True)
    p.table(544, 478, 720, 230, "Date coverage per table (latest capture)",
            ["StorageMetrics.layer", "StorageMetrics.TableKey", "StorageMetrics.row_count", "StorageMetrics.size_mb", "StorageMetrics.first_date",
             "StorageMetrics.last_date", "StorageMetrics.coverage_days", "StorageMetrics.captured_at"],
            order=("StorageMetrics.row_count", "desc"), font=8,
            filters=[is_true("StorageMetrics.IsLatest")])
    pages.append(p)

    # 12 --------------------------------------------------------------- DE queries
    p = Page("DE: Query Layer", "DE Dashboard: Query Layer Performance",
             "Timed dashboard queries against the DuckDB mart (benchmarked after every batch load)")
    p.asof()
    p.slicers([("QueryLog.Run", "Benchmark run"), ("QueryLog.dashboard", "Dashboard"), ("QueryLog.status", "Status")])
    p.cards([("QueryLog.Queries Executed", "Queries executed", NAVY2),
             ("QueryLog.Query Runs", "Benchmark runs", BLUE),
             ("QueryLog.Avg Query Time (ms)", "Avg execution (ms)", TEAL),
             ("QueryLog.Max Query Time (ms)", "Slowest query (ms)", ORANGE),
             ("QueryLog.Queries Under 1s %", "Queries under 1 s", GREEN),
             ("QueryLog.Query Error Rate %", "Query error rate", RED),
             ("QueryLog.Rows Returned", "Rows returned", PURPLE)])
    p.chart("clusteredColumnChart", 16, 242, 1248, 236, "Average execution time (ms) per dashboard widget",
            "QueryLog.WidgetLabel", ["QueryLog.Avg Query Time (ms)"], colours=[TEAL], legend=False, labels=True,
            order=("QueryLog.Avg Query Time (ms)", "desc"))
    p.chart("clusteredColumnChart", 16, 486, 520, 222, "Average execution time (ms) by dashboard and run",
            "QueryLog.dashboard", ["QueryLog.Avg Query Time (ms)"], series="QueryLog.Run", labels=True)
    p.table(544, 486, 720, 222, "Query log",
            ["QueryLog.executed_at", "QueryLog.query_id", "QueryLog.dashboard", "QueryLog.widget",
             "QueryLog.duration_ms", "QueryLog.rows_returned", "QueryLog.status"],
            order=("QueryLog.duration_ms", "desc"), font=8)
    pages.append(p)

    # 13 --------------------------------------------------------------- DE quality / refresh history
    p = Page("DE: Quality, Alerts & Refreshes", "DE Dashboard: Data Quality, Alerts & Refresh History",
             "Oversampled data per refresh, transformation step timings, data quality checks and how fast excursion alerts are raised")
    p.asof()
    p.slicers([("GenerationLog.Refresh", "Refresh (generated data)"), ("TransformLog.Pipeline", "Pipeline"),
               ("DQResults.severity", "DQ check severity"), ("AlertLog.RaisedBy", "Alert raised by")])
    p.cards([("GenerationLog.Rows Generated", "Rows generated", NAVY2),
             ("TransformLog.Transform Runs", "Pipeline runs", BLUE),
             ("TransformLog.Rows Transformed", "Rows transformed", TEAL),
             ("DQResults.DQ Checks Run", "DQ checks run", PURPLE),
             ("DQResults.DQ Pass Rate %", "DQ pass rate", GREEN),
             ("AlertLog.Alerts Raised", "Alerts raised", ORANGE),
             ("AlertLog.Alert Latency Avg (s)", "Avg alert latency (s)", RED)])
    p.chart("columnChart", 16, 242, 520, 228, "Rows generated per refresh by source file", "GenerationLog.Refresh",
            ["GenerationLog.Rows Generated"], series="GenerationLog.Source", labels=False,
            colours={"07 IoT sensors": PURPLE, "04 Warehouse snapshots": BLUE, "03 Mfr delivery": TEAL,
                     "02 Manufacturing": ORANGE, "01 Master": GREY})
    p.chart("clusteredBarChart", 544, 242, 720, 228, "Time spent per transformation step (s)", "TransformLog.step_name",
            ["TransformLog.Transform Duration (s)"], series="TransformLog.Pipeline",
            colours={"Stream pipeline (every minute)": PURPLE, "Batch pipeline (every 5 min)": TEAL}, labels=True,
            order=("TransformLog.Transform Duration (s)", "desc"))
    p.matrix(16, 478, 720, 230, "Data quality checks (all runs)", "DQResults.check_name",
             ["DQResults.DQ Checks Run", "DQResults.DQ Checks Passed", "DQResults.DQ Checks Failed",
              "DQResults.DQ Pass Rate %"], order=("DQResults.DQ Checks Run", "desc"))
    p.chart("barChart", 744, 478, 520, 230, "Excursion alerts by type and severity", "AlertLog.excursion_type",
            ["AlertLog.Alerts Raised"], series="AlertLog.severity", colours={"Critical": RED, "Major": ORANGE},
            labels=True)
    pages.append(p)
    return pages


def main():
    global FIELDS, MEASURES
    bim, FIELDS, MEASURES = build_model()
    pages = build_pages()
    report = {
        "config": json.dumps({"version": "5.43", "themeCollection": {}, "activeSectionIndex": 0,
                              "defaultDrillFilterOtherVisuals": True,
                              "settings": {"useNewFilterPaneExperience": True, "allowChangeFilterTypes": True,
                                           "useStylableVisualContainerHeader": True, "exportDataMode": 1,
                                           "useEnhancedTooltips": True}}),
        "layoutOptimization": 0, "resourcePackages": [],
        "sections": [p.section(i) for i, p in enumerate(pages)]}
    rdir = os.path.join(HERE, f"{NAME}.Report")
    sdir = os.path.join(HERE, f"{NAME}.SemanticModel")
    os.makedirs(rdir, exist_ok=True)
    os.makedirs(sdir, exist_ok=True)
    with open(os.path.join(rdir, "report.json"), "w", encoding="utf-8") as f:
        json.dump(report, f, indent=2)
    with open(os.path.join(rdir, "definition.pbir"), "w", encoding="utf-8") as f:
        json.dump({"version": "1.0", "datasetReference": {"byPath": {"path": f"../{NAME}.SemanticModel"},
                                                          "byConnection": None}}, f, indent=2)
    with open(os.path.join(sdir, "model.bim"), "w", encoding="utf-8") as f:
        json.dump(bim, f, indent=2)
    with open(os.path.join(sdir, "definition.pbism"), "w", encoding="utf-8") as f:
        json.dump({"version": "1.0", "settings": {}}, f, indent=2)
    with open(os.path.join(HERE, f"{NAME}.pbip"), "w", encoding="utf-8") as f:
        json.dump({"version": "1.0", "artifacts": [{"report": {"path": f"{NAME}.Report"}}],
                   "settings": {"enableAutoRecovery": True}}, f, indent=2)
    nvis = sum(len(p.visuals) for p in pages)
    print(f"Wrote {NAME}.pbip: {len(pages)} pages, {nvis} visuals, {len(bim['model']['tables'])} tables, "
          f"{sum(len(t['measures']) for t in bim['model']['tables'])} measures. ExportFolder = {EXPORTS}")


if __name__ == "__main__":
    main()
