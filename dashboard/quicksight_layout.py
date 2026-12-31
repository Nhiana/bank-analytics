"""The pages and charts of the QuickSight dashboard, as code. quicksight_deploy.py sends them to AWS."""
from itertools import count

BLUE, ORANGE, AQUA = "#257DE0", "#F47230", "#00B894"
INK, MUTED = "#191919", "#666666"
PALETTE = [BLUE, ORANGE, AQUA, "#F2A600", "#EE7FAC", "#008A17", "#6A4CE2", "#EC4647"]
_ids = count(1)


# ---------------- number formats ----------------
def number(decimals=0, suffix="", scale="NONE"):
    return {"NumberDisplayFormatConfiguration": {
        "DecimalPlacesConfiguration": {"DecimalPlaces": decimals}, "NumberScale": scale,
        "SeparatorConfiguration": {"ThousandsSeparator": {"Symbol": "COMMA", "Visibility": "VISIBLE"}},
        **({"Suffix": suffix} if suffix else {})}}


PLAIN = {"NumberDisplayFormatConfiguration": {"DecimalPlacesConfiguration": {"DecimalPlaces": 0}, "NumberScale": "NONE",
         "SeparatorConfiguration": {"ThousandsSeparator": {"Symbol": "COMMA", "Visibility": "HIDDEN"}}}}
PERCENT = {"PercentageDisplayFormatConfiguration": {"DecimalPlacesConfiguration": {"DecimalPlaces": 1}}}
CZK = number(suffix=" CZK")
CZK_M = number(1, scale="MILLIONS")
CZK_AXIS = number(0, scale="MILLIONS")


# ---------------- fields ----------------
def col(ds, name):
    return {"DataSetIdentifier": ds, "ColumnName": name}


def fid(name):
    return f"f{next(_ids)}-{name.lower().replace(' ', '-')}"


def total(ds, name, fmt=None, how="SUM"):
    return {"NumericalMeasureField": {"FieldId": fid(name), "Column": col(ds, name),
            "AggregationFunction": {"SimpleNumericalAggregation": how},
            "FormatConfiguration": {"FormatConfiguration": fmt or number()}}}


def group(ds, name):
    return {"CategoricalDimensionField": {"FieldId": fid(name), "Column": col(ds, name)}}


def month(ds, name):
    return {"DateDimensionField": {"FieldId": fid(name), "Column": col(ds, name), "DateGranularity": "MONTH",
            "FormatConfiguration": {"DateTimeFormat": "MMM YYYY"}}}


def field_id(field):
    return next(iter(field.values()))["FieldId"]


def biggest_first(measure):
    return [{"FieldSort": {"FieldId": field_id(measure), "Direction": "DESC"}}]


# ---------------- charts ----------------
def base(title, subtitle=None):
    return {"VisualId": f"v{next(_ids)}", "Title": {"Visibility": "VISIBLE", "FormatText": {
                "RichText": f'<visual-title><inline font-size="18px"><b>{title}</b></inline></visual-title>'}},
            "Subtitle": {"Visibility": "VISIBLE", "FormatText": {
                "RichText": f'<visual-subtitle><inline font-size="14px">{subtitle}</inline></visual-subtitle>'}} if subtitle else {"Visibility": "HIDDEN"}}


NO_AXIS_TITLE = {"Visibility": "HIDDEN"}
BIG = {"FontSize": {"Relative": "LARGE"}, "FontColor": INK}
TICKS = {"TickLabelOptions": {"LabelOptions": {"Visibility": "VISIBLE", "FontConfiguration": BIG}}}
NAMES = {"TickLabelOptions": {"LabelOptions": {"Visibility": "VISIBLE", "FontConfiguration": {       # smaller, so long names fit
    "FontSize": {"Relative": "MEDIUM"}, "FontColor": INK}}}}
BIG_LEGEND = {"Visibility": "VISIBLE", "Position": "TOP", "Title": {"Visibility": "HIDDEN"}, "ValueFontConfiguration": BIG}


def by_name(category):
    return [{"FieldSort": {"FieldId": field_id(category), "Direction": "ASC"}}]


LABELS = {"Visibility": "VISIBLE", "Overlap": "DISABLE_OVERLAP", "LabelFontConfiguration": {"FontSize": {"Relative": "LARGE"}}}


# One colour per meaning, the same on every page
COLOURS = {"Classic": BLUE, "Gold": "#F2A600", "Junior": AQUA, "Men": BLUE, "Women": "#EE7FAC",
           "Weekday": BLUE, "Weekend": ORANGE, "High": "#EC4647", "Medium": "#F2A600", "Yes": AQUA, "No": "#B8BEC6",
           "Finished - paid": "#008A17", "Running - OK": BLUE, "Running - in debt": "#F2A600", "Finished - not paid": "#EC4647",
           "Large withdrawal": BLUE, "Negative balance": ORANGE, "Rapid withdrawals": "#6A4CE2"}


def paint(field, names):
    return {"VisualPalette": {"ColorMap": [{"Element": {"FieldId": field_id(field), "FieldValue": n}, "Color": COLOURS[n]}
                                           for n in names]}}


def click_filters():
    """A click on a data point filters the other charts of the page (those with the same data). A second click undoes it."""
    n = next(_ids)
    return {"Actions": [{"CustomActionId": f"a{n}", "Name": f"Filter the page {n}", "Status": "ENABLED", "Trigger": "DATA_POINT_CLICK",
                         "ActionOperations": [{"FilterOperation": {
                             "SelectedFieldsConfiguration": {"SelectedFieldOptions": "ALL_FIELDS"},
                             "TargetVisualsConfiguration": {"SameSheetTargetVisualConfiguration": {
                                 "TargetVisualOptions": "ALL_VISUALS"}}}}]}]}


def donut(title, category, measure, names, subtitle=None):
    return {"PieChartVisual": {**base(title, subtitle), **click_filters(), "ChartConfiguration": {
        "FieldWells": {"PieChartAggregatedFieldWells": {"Category": [category], "Values": [measure]}},
        "SortConfiguration": {"CategorySort": biggest_first(measure)},
        "DonutOptions": {"ArcOptions": {"ArcThickness": "MEDIUM"}, "DonutCenterOptions": {"LabelVisibility": "VISIBLE"}},
        "CategoryLabelOptions": NO_AXIS_TITLE, "ValueLabelOptions": NO_AXIS_TITLE,
        "Legend": {**BIG_LEGEND, "Position": "BOTTOM", "ValueFontConfiguration": {"FontSize": {"Relative": "MEDIUM"}, "FontColor": INK}},
        "DataLabels": {"Visibility": "VISIBLE", "CategoryLabelVisibility": "HIDDEN", "MeasureLabelVisibility": "VISIBLE",
                       "Position": "OUTSIDE", "LabelContent": "PERCENT", "Overlap": "DISABLE_OVERLAP",
                       "LabelFontConfiguration": {"FontSize": {"Relative": "LARGE"}}},
        "Tooltip": {"TooltipVisibility": "VISIBLE", "SelectedTooltipType": "BASIC"}, **paint(category, names)}}}


def treemap(title, category, measure, shade, subtitle=None):
    return {"TreeMapVisual": {**base(title, subtitle), **click_filters(), "ChartConfiguration": {
        "FieldWells": {"TreeMapAggregatedFieldWells": {"Groups": [category], "Sizes": [measure], "Colors": [shade]}},
        "SortConfiguration": {"TreeMapSort": biggest_first(measure)},
        "GroupLabelOptions": NO_AXIS_TITLE, "SizeLabelOptions": NO_AXIS_TITLE, "ColorLabelOptions": NO_AXIS_TITLE,
        "ColorScale": {"Colors": [{"Color": "#CFE3FA"}, {"Color": BLUE}], "ColorFillType": "GRADIENT"}, "Legend": {"Visibility": "HIDDEN"},
        "DataLabels": LABELS, "Tooltip": {"TooltipVisibility": "VISIBLE", "SelectedTooltipType": "BASIC"}}}}


def kpi(title, measure):
    return {"KPIVisual": {**base(title), "ChartConfiguration": {
        "FieldWells": {"Values": [measure]},
        "KPIOptions": {"PrimaryValueFontConfiguration": {"FontSize": {"Relative": "EXTRA_LARGE"}, "FontColor": INK}}}}}


def bars(title, category, measures, color=None, horizontal=False, sort=None, limit=None, stacked=None, subtitle=None, names=()):
    many = len(measures) > 1 or color is not None
    config = {
        "FieldWells": {"BarChartAggregatedFieldWells": {"Category": [category], "Values": measures,
                                                        **({"Colors": [color]} if color else {})}},
        "Orientation": "HORIZONTAL" if horizontal else "VERTICAL", "BarsArrangement": stacked or "CLUSTERED",
        "CategoryLabelOptions": NO_AXIS_TITLE, "ValueLabelOptions": NO_AXIS_TITLE, "ColorLabelOptions": NO_AXIS_TITLE,
        "CategoryAxis": NAMES if horizontal else TICKS,
        "ValueAxis": {"AxisLineVisibility": "HIDDEN", "GridLineVisibility": "HIDDEN",
                      "TickLabelOptions": {"LabelOptions": {"Visibility": "HIDDEN"}}},
        "Legend": BIG_LEGEND if many else {"Visibility": "HIDDEN"},
        "DataLabels": LABELS, "Tooltip": {"TooltipVisibility": "VISIBLE", "SelectedTooltipType": "BASIC"}}
    order = {}
    if sort:
        order["CategorySort"] = sort
    if limit:
        order["CategoryItemsLimit"] = {"ItemsLimit": limit, "OtherCategories": "EXCLUDE"}
    if order:
        config["SortConfiguration"] = order
    if color and names:
        config.update(paint(color, names))
    return {"BarChartVisual": {**base(title, subtitle), **click_filters(), "ChartConfiguration": config}}


def lines(title, category, measures, subtitle=None):
    return {"LineChartVisual": {**base(title, subtitle), **click_filters(), "ChartConfiguration": {
        "FieldWells": {"LineChartAggregatedFieldWells": {"Category": [category], "Values": measures}},
        "SortConfiguration": {"CategorySort": [{"FieldSort": {"FieldId": field_id(category), "Direction": "ASC"}}]},
        "Type": "LINE", "XAxisLabelOptions": NO_AXIS_TITLE, "PrimaryYAxisLabelOptions": NO_AXIS_TITLE,
        "PrimaryYAxisDisplayOptions": {"AxisOptions": NAMES},
        "Legend": BIG_LEGEND,
        "Tooltip": {"TooltipVisibility": "VISIBLE", "SelectedTooltipType": "BASIC"}}}}


def heatmap(title, row, column, value, subtitle=None):
    return {"HeatMapVisual": {**base(title, subtitle), **click_filters(), "ChartConfiguration": {
        "FieldWells": {"HeatMapAggregatedFieldWells": {"Rows": [row], "Columns": [column], "Values": [value]}},
        "SortConfiguration": {
            "HeatMapRowSort": [{"FieldSort": {"FieldId": field_id(row), "Direction": "ASC"}}],
            "HeatMapColumnSort": [{"FieldSort": {"FieldId": field_id(column), "Direction": "ASC"}}]},
        "RowLabelOptions": NO_AXIS_TITLE, "ColumnLabelOptions": NO_AXIS_TITLE,
        "ColorScale": {"Colors": [{"Color": "#EAF3FD"}, {"Color": BLUE}], "ColorFillType": "GRADIENT"},
        "Legend": {"Visibility": "HIDDEN"}, "DataLabels": LABELS,
        "RowAxisDisplayOptions": TICKS, "ColumnAxisDisplayOptions": TICKS}}}


def table(title, ds, columns, sort, width, subtitle=None):
    """width: pixels per column, one number or a list   columns: [(name, format or None)]   sort: [(name, ASC/DESC)]"""
    fields = [{"FieldId": fid(n), "Column": col(ds, n), **({"FormatConfiguration": f} if f else {})} for n, f in columns]
    widths = width if isinstance(width, list) else [width] * len(fields)
    ids = {n: f["FieldId"] for (n, _), f in zip(columns, fields)}
    return {"TableVisual": {**base(title, subtitle), "ChartConfiguration": {
        "FieldWells": {"TableUnaggregatedFieldWells": {"Values": fields}},
        "SortConfiguration": {"RowSort": [{"FieldSort": {"FieldId": ids[n], "Direction": d}} for n, d in sort]},
        "FieldOptions": {"SelectedFieldOptions": [{"FieldId": f["FieldId"], "Width": f"{w}px"} for f, w in zip(fields, widths)]},
        "TableOptions": {"HeaderStyle": {"FontConfiguration": {"FontWeight": {"Name": "BOLD"}, "FontSize": {"Relative": "LARGE"}}},
                         "CellStyle": {"Height": 32, "FontConfiguration": {"FontSize": {"Relative": "LARGE"}}}}}}}


NUMBER_CELL = {"NumberFormatConfiguration": {"FormatConfiguration": PLAIN}}
CZK_CELL = {"NumberFormatConfiguration": {"FormatConfiguration": number()}}
DAY_CELL = {"DateTimeFormatConfiguration": {"DateTimeFormat": "YYYY-MM-DD"}}


# ---------------- pages ----------------
def page(name, heading, text, rows):
    """rows: [(height, [(width, visual or [(height, visual), ...]), ...]), ...]  - 36 columns wide, a list = charts below each other"""
    sheet, box = f"s{next(_ids)}", f"t{next(_ids)}"
    elements = [{"ElementId": box, "ElementType": "TEXT_BOX", "ColumnIndex": 0, "ColumnSpan": 36, "RowIndex": 0, "RowSpan": 2}]
    visuals, y = [], 2
    for height, items in rows:
        x = 0
        for width, visual in items:
            top = y
            for part, chart in visual if isinstance(visual, list) else [(height, visual)]:
                visuals.append(chart)
                elements.append({"ElementId": next(iter(chart.values()))["VisualId"], "ElementType": "VISUAL",
                                 "ColumnIndex": x, "ColumnSpan": width, "RowIndex": top, "RowSpan": part})
                top += part
            assert top == y + height, (name, top)
            x += width
        assert x == 36, (name, x)
        y += height
    content = (f'<text-box>\n  <inline color="{INK}" font-size="24px"><b>{heading}</b></inline>\n  <br/>\n'
               f'  <inline color="{MUTED}" font-size="14px">{text}</inline>\n</text-box>')
    return {"SheetId": sheet, "Name": name, "ContentType": "INTERACTIVE", "Visuals": visuals,
            "TextBoxes": [{"SheetTextBoxId": box, "Content": content}],
            "Layouts": [{"Configuration": {"GridLayout": {"Elements": elements, "CanvasSizeOptions": {
                "ScreenCanvasSizeOptions": {"ResizeOption": "FIXED", "OptimizedViewPortWidth": "1600px"}}}}}]}


def day(ds, name):
    field = month(ds, name)
    field["DateDimensionField"].update(DateGranularity="DAY", FormatConfiguration={"DateTimeFormat": "D MMM"})
    return field


def pages():
    count = number()
    regional, top = total("loans", "Default rate", PERCENT, "AVERAGE"), total("customers", "Latest balance", CZK)
    card_age, alert_day = group("cards", "Age band"), day("alerts", "Date")
    return [
        page("Overview", "Banking customer and loan analytics",
             "Berka bank data, 1993 to 1998. Amounts in Czech koruna (CZK).", [
                 (3, [(9, kpi("Customers", total("customers", "Customer number", count, "COUNT"))),
                      (9, kpi("Loans", total("loans", "Loan", count, "COUNT"))),
                      (9, kpi("Loan default rate", total("loans", "Default rate", PERCENT, "AVERAGE"))),
                      (9, kpi("Transactions", total("monthly", "Transactions")))]),
                 (11, [(17, lines("Money in and money out per month", month("monthly", "Month"),
                                  [total("monthly", "Money in", CZK_AXIS), total("monthly", "Money out", CZK_AXIS)], "Million CZK")),
                       (9, donut("When do customers bank?", group("monthly", "Day type"), total("monthly", "Transactions"),
                                 ["Weekday", "Weekend"], "Transactions, 5 weekdays and 2 weekend days")),
                       (10, bars("Loan default rate by region", group("loans", "Region"), [regional], horizontal=True,
                                 sort=biggest_first(regional), subtitle="Highest risk first"))])]),
        page("Loan risk", "Loan risk", "A loan counts as default when it was not paid, or when the customer is in debt.", [
            (3, [(12, kpi("Total loan amount", total("loans", "Loan amount", CZK))),
                 (12, kpi("Amount in default", total("loans", "Amount at risk", CZK))),
                 (12, kpi("Loan default rate", total("loans", "Default rate", PERCENT, "AVERAGE")))]),
            (11, [(13, donut("Loans by status", group("loans", "Loan status"), total("loans", "Loan", count, "COUNT"),
                             ["Finished - paid", "Running - OK", "Running - in debt", "Finished - not paid"], "Number of loans")),
                  (10, heatmap("Default rate by gender and age", group("loans", "Age band"), group("loans", "Gender"),
                               total("loans", "Default rate", PERCENT, "AVERAGE"), "Darker means more risk. Grey means no loans")),
                  (13, treemap("Where is the money at risk?", group("loans", "Region"), total("loans", "Amount at risk", CZK_M),
                               total("loans", "Default rate", PERCENT, "AVERAGE"), "Bigger box = more money in default. Darker = higher default rate"))])]),
        page("Customers and cards", "Customers and cards", "Who the customers are, and which cards they use.", [
            (14, [(9, [(7, donut("Customers by gender", group("customers", "Gender"),
                                 total("customers", "Customer number", count, "COUNT"), ["Women", "Men"])),
                       (7, donut("Cards by type", group("cards", "Card type"), total("cards", "Card", count, "COUNT"),
                                 ["Classic", "Gold", "Junior"]))]),
                  (13, bars("Which card at which age?", card_age, [total("cards", "Card", count, "COUNT")],
                            color=group("cards", "Card type"), sort=by_name(card_age), stacked="STACKED",
                            names=["Classic", "Gold", "Junior"], subtitle="Number of cards")),
                  (14, bars("Top 10 customers by balance", group("customers", "Customer"), [top], horizontal=True,
                            sort=biggest_first(top), limit=10, subtitle="Latest balance of all accounts they own"))])]),
        page("Customer history", "Customer history (SCD type 2)",
             "When a customer moves, the old version is closed and a new version is added. The moves are simulated.", [
                 (14, [(10, [(3, kpi("Customers who moved", total("history", "Customer number", count, "DISTINCT_COUNT"))),
                            (11, donut("Is the version current?", group("history", "Current"),
                                       total("history", "Surrogate key", count, "COUNT"), ["Yes", "No"],
                                       "Each customer has exactly one current version"))]),
                       (26, table("All versions", "history",
                                  [("Customer number", NUMBER_CELL), ("Version", NUMBER_CELL), ("Surrogate key", NUMBER_CELL),
                                   ("District", None), ("Region", None), ("Valid from", DAY_CELL), ("Valid to", DAY_CELL),
                                   ("Current", None)], [("Customer number", "ASC"), ("Version", "ASC")], 136))])]),
        page("Fraud alerts", "Real-time fraud alerts",
             "The alert rules of the Lambda, applied to the raw events that Firehose stored in S3.", [
                 (3, [(12, kpi("Alerts", total("alerts", "Account", count, "COUNT"))),
                      (12, kpi("Accounts with an alert", total("alerts", "Account", count, "DISTINCT_COUNT"))),
                      (12, kpi("Largest single amount", total("alerts", "Amount", CZK, "MAX")))]),
                 (11, [(11, donut("Alerts by rule", group("alerts", "Rule"), total("alerts", "Account", count, "COUNT"),
                                 ["Large withdrawal", "Negative balance", "Rapid withdrawals"])),
                       (9, bars("Alerts per day", alert_day, [total("alerts", "Account", count, "COUNT")],
                                 color=group("alerts", "Severity"), sort=by_name(alert_day), stacked="STACKED",
                                 names=["High", "Medium"], subtitle="By severity")),
                       (16, table("All alerts", "alerts",
                                  [("Date", DAY_CELL), ("Account", NUMBER_CELL), ("Rule", None), ("Severity", None),
                                   ("Amount", CZK_CELL), ("Balance", CZK_CELL)], [("Date", "DESC")], [105, 85, 170, 95, 95, 95]))])]),
    ]
