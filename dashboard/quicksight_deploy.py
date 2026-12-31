"""
Creates the QuickSight dashboard as code: data source -> 6 datasets (SPICE) -> theme -> analysis -> dashboard.
Safe to run again: everything that exists is updated. Every name starts with priyanka-bank, nothing else is touched.

PowerShell, project folder, .venv active:   python dashboard\\quicksight_deploy.py
"""
import sys
import time

import boto3

from quicksight_layout import INK, MUTED, PALETTE, pages
from quicksight_queries import QUERIES

PREFIX, WORKGROUP, NAME = "priyanka-bank", "priyanka-bank-quicksight", "Banking Customer and Loan Analytics"

SOURCE_ACTIONS = ["DescribeDataSource", "DescribeDataSourcePermissions", "PassDataSource", "UpdateDataSource", "DeleteDataSource",
                  "UpdateDataSourcePermissions"]
DATASET_ACTIONS = ["DescribeDataSet", "DescribeDataSetPermissions", "PassDataSet", "DescribeIngestion", "ListIngestions",
                   "UpdateDataSet", "DeleteDataSet", "CreateIngestion", "CancelIngestion", "UpdateDataSetPermissions"]
THEME_ACTIONS = ["DescribeTheme", "DescribeThemeAlias", "ListThemeAliases", "ListThemeVersions", "DeleteTheme", "UpdateTheme",
                 "CreateThemeAlias", "DeleteThemeAlias", "UpdateThemeAlias", "UpdateThemePermissions", "DescribeThemePermissions"]
ANALYSIS_ACTIONS = ["RestoreAnalysis", "UpdateAnalysisPermissions", "DeleteAnalysis", "DescribeAnalysisPermissions",
                    "QueryAnalysis", "DescribeAnalysis", "UpdateAnalysis"]
DASHBOARD_ACTIONS = ["DescribeDashboard", "ListDashboardVersions", "UpdateDashboardPermissions", "QueryDashboard", "UpdateDashboard",
                     "DeleteDashboard", "UpdateDashboardPublishedVersion", "DescribeDashboardPermissions"]


def dataset(name, source_arn):
    sql, columns = QUERIES[name]
    return {
        "DataSetId": f"{PREFIX}-v2-{name}", "Name": f"{PREFIX}-v2-{name}", "ImportMode": "SPICE",
        "PhysicalTableMap": {name: {"CustomSql": {
            "DataSourceArn": source_arn, "Name": name, "SqlQuery": sql.strip(),
            "Columns": [{"Name": c, "Type": kind} for c, (kind, _) in columns.items()]}}},
        "LogicalTableMap": {f"{name}-named": {"Alias": name, "Source": {"PhysicalTableId": name}, "DataTransforms": [
            {"RenameColumnOperation": {"ColumnName": c, "NewColumnName": label}} for c, (_, label) in columns.items()]}}}


def theme():
    return {"ThemeId": f"{PREFIX}-theme", "Name": f"{PREFIX}-theme", "BaseThemeId": "CLASSIC", "Configuration": {
        "DataColorPalette": {"Colors": PALETTE, "MinMaxGradient": ["#EAF3FD", PALETTE[0]], "EmptyFillColor": "#E6E6E6"},
        "UIColorPalette": {"PrimaryForeground": INK, "PrimaryBackground": "#FFFFFF", "SecondaryForeground": MUTED,
                           "SecondaryBackground": "#F4F5F7", "Accent": PALETTE[0], "AccentForeground": "#FFFFFF"},
        "Sheet": {"Tile": {"Border": {"Show": False}},
                  "TileLayout": {"Gutter": {"Show": True}, "Margin": {"Show": True}}}}}


class Deployer:
    def __init__(self, qs, account, user_arn):
        self.qs, self.account, self.user = qs, account, user_arn

    def owner(self, actions):
        return [{"Principal": self.user, "Actions": [f"quicksight:{a}" for a in actions]}]

    def upsert(self, kind, request, actions):
        """Create; if it exists already, update. kind = data_source / data_set / theme / analysis / dashboard"""
        try:
            result = getattr(self.qs, f"create_{kind}")(AwsAccountId=self.account, Permissions=self.owner(actions), **request)
            word = "created"
        except self.qs.exceptions.ResourceExistsException:
            update = {k: v for k, v in request.items() if not (kind == "data_source" and k == "Type")}
            result = getattr(self.qs, f"update_{kind}")(AwsAccountId=self.account, **update)
            word = "updated"
        print(f"  {request["Name"]:55s}{word}")
        return result, word

    def wait(self, describe, what, limit=300):
        """describe() -> (status, errors)"""
        for _ in range(limit // 3):
            status, errors = describe()
            if "SUCCESSFUL" in status or status == "COMPLETED":
                return
            if "FAILED" in status or status == "CANCELLED":
                raise SystemExit(f"{what}: {status}\n  {errors}")
            time.sleep(3)
        raise SystemExit(f"{what}: still not ready after {limit} seconds. Run the script again.")

    def run(self):
        qs, acc = self.qs, self.account
        print("1. Data source (Athena)")
        sid = f"{PREFIX}-v2-athena"
        source, _ = self.upsert("data_source", {"DataSourceId": sid, "Name": sid, "Type": "ATHENA",
                                "DataSourceParameters": {"AthenaParameters": {"WorkGroup": WORKGROUP}},
                                "SslProperties": {"DisableSsl": False}}, SOURCE_ACTIONS)

        def source_state():
            d = qs.describe_data_source(AwsAccountId=acc, DataSourceId=sid)["DataSource"]
            return d["Status"], d.get("ErrorInfo")
        self.wait(source_state, "Data source")

        print("2. Datasets")
        arns, loads = {}, []
        for name in QUERIES:
            request = dataset(name, source["Arn"])
            result, word = self.upsert("data_set", request, DATASET_ACTIONS)
            arns[name] = result["Arn"]
            load = result.get("IngestionId")
            if not load:                                     # nothing changed in the query: load the newest data anyway
                load = f"manual-{int(time.time())}"
                qs.create_ingestion(AwsAccountId=acc, DataSetId=request["DataSetId"], IngestionId=load)
            loads.append((request["DataSetId"], load))
        for did, load in loads:
            def load_state():
                i = qs.describe_ingestion(AwsAccountId=acc, DataSetId=did, IngestionId=load)["Ingestion"]
                load_state.rows = i.get("RowInfo", {}).get("RowsIngested")
                return i["IngestionStatus"], i.get("ErrorInfo")
            self.wait(load_state, f"Loading {did}")
            print(f"  {did:42s}{load_state.rows or 0:>8,} rows loaded")

        print("3. Theme, analysis, dashboard")
        look, _ = self.upsert("theme", theme(), THEME_ACTIONS)
        theme_arn = f"arn:aws:quicksight:{qs.meta.region_name}:{acc}:theme/{PREFIX}-theme"
        self.wait(lambda: (lambda v: (v["Status"], v.get("Errors")))(
            qs.describe_theme(AwsAccountId=acc, ThemeId=f"{PREFIX}-theme")["Theme"]["Version"]), "Theme")
        definition = {"DataSetIdentifierDeclarations": [{"Identifier": n, "DataSetArn": a} for n, a in arns.items()],
                      "Sheets": pages()}
        self.upsert("analysis", {"AnalysisId": f"{PREFIX}-v2-analysis", "Name": f"{PREFIX}-v2-analysis", "ThemeArn": theme_arn,
                                 "Definition": definition}, ANALYSIS_ACTIONS)
        self.wait(lambda: (lambda a: (a["Status"], a.get("Errors")))(
            qs.describe_analysis(AwsAccountId=acc, AnalysisId=f"{PREFIX}-v2-analysis")["Analysis"]), "Analysis")
        did = f"{PREFIX}-v2-dashboard"
        result, word = self.upsert("dashboard", {"DashboardId": did, "Name": f"{PREFIX}: {NAME}", "ThemeArn": theme_arn,
                                                 "Definition": definition}, DASHBOARD_ACTIONS)
        version = int(result["VersionArn"].split("/")[-1])
        self.wait(lambda: (lambda v: (v["Status"], v.get("Errors")))(
            qs.describe_dashboard(AwsAccountId=acc, DashboardId=did, VersionNumber=version)["Dashboard"]["Version"]), "Dashboard")
        if word == "updated":
            qs.update_dashboard_published_version(AwsAccountId=acc, DashboardId=did, VersionNumber=version)
        print("\nDone. Open QuickSight > Dashboards > priyanka-bank: " + NAME)


def find_user(session, account, email):
    """My own QuickSight user. Users live in the region where the QuickSight account was created."""
    for region in (session.region_name, "us-east-1", "eu-west-1"):
        qs = session.client("quicksight", region_name=region)
        try:
            for p in qs.get_paginator("list_users").paginate(AwsAccountId=account, Namespace="default"):
                for u in p["UserList"]:
                    if u["UserName"].lower().endswith(email.lower()):
                        return u["Arn"]
            return None
        except qs.exceptions.AccessDeniedException:
            continue
        except qs.exceptions.ClientError as e:
            if "identity region" not in str(e).lower() and "endpoint" not in str(e).lower():
                raise
    return None


def main():
    session = boto3.Session(region_name="eu-west-2")
    me = session.client("sts").get_caller_identity()
    email = me["Arn"].split("/")[-1]
    user = find_user(session, me["Account"], email)
    if not user:
        sys.exit("Your QuickSight user was not found. Open QuickSight once in the console, then run this again.")
    Deployer(session.client("quicksight"), me["Account"], user).run()


if __name__ == "__main__":
    main()
