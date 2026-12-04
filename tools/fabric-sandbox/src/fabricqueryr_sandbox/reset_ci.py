"""Reap interrupted tests inside an already verified integration workspace."""

import re
from urllib.parse import quote
from uuid import UUID

import httpx
import pyodbc
from azure.core.exceptions import ResourceNotFoundError

from .fabric_api import TERMINAL_JOB_STATES
from .kusto_api import INGESTION_TABLE_COMMAND, KustoApi
from .shiny_sandbox import complete_operation
from .sql_api import SQL_AUDIENCE, _odbc_connection_settings
from .storage import LAKEHOUSES, directory_entries, inside, relative_path

JOB_TYPES = {
    "Notebook": "RunNotebook",
    "DataPipeline": "Execute",
    "SparkJobDefinition": "SparkJob",
}
LIVY_TERMINAL = {"canceled", "cancelled", "dead", "ended", "error", "killed", "success"}
TEMP_NOTEBOOK = re.compile(r"^fabricqueryr_(probe|operation|jupyter)_[A-Za-z0-9_-]+$")
TEMP_SQL = re.compile(
    r"^(fabricqueryr_(r_write|adbc_write|case_[0-9]+|unsigned_[0-9]+|timestamp_[0-9]+|narrowing_[0-9]+|dictionary_[0-9]+|records_[0-9]+|playground_[0-9]+_[0-9]+)|rollback_[0-9a-f]+)$"
)
TEMP_KQL = re.compile(
    r"^fabricqueryr_((mixed|cleanup|decimal|r_create|storage|unsigned)_[A-Za-z0-9_-]+|playground_events)$"
)
TEMP_FILES = re.compile(
    r"^fabricqueryr(?:-(?:tests|staging|decimal-export|kql-export)$|-(?:datetime|livy-languages|livy-dependencies|encoding|collision)-[A-Za-z0-9_-]+$|_(?:dependencies|job_override|discovery|case|mixed|cleanup|csv_transform)_[A-Za-z0-9_-]+$|_recovery$)"
)
TEMP_SHORTCUT = re.compile(
    r"^fabricqueryr_(shortcut_live|table_shortcut_[A-Za-z0-9_-]+|bulk_[A-Za-z0-9_-]+|csv_transform_[A-Za-z0-9_-]+|external_[A-Za-z0-9_-]+|case_[A-Za-z0-9_-]+|playground_[0-9]+)$"
)
# These are outputs recreated by write tests/the playground, never seed fixtures.
# Removing the entire disposable table removes its old Delta files and log too.
TEMP_TABLES = {
    "fabricqueryr_csv_load",
    "fabricqueryr_r_load",
    "fabricqueryr_expected_failure",
    "fabricqueryr_recovered_load",
    "fabricqueryr_lazy_arrow_load",
    "fabricqueryr_complex_arrow_load",
    "fabricqueryr_playground_orders",
}
TEMP_PLAYGROUND = re.compile(
    r"^(fabricqueryr-demo-[0-9]+-[0-9]+\.csv|kql-export-[A-Za-z0-9_-]+)$"
)


def scratch_path(path):
    parts = relative_path(path).split("/")
    if len(parts) >= 2 and parts[0] == "Files":
        return bool(TEMP_FILES.fullmatch(parts[1])) or (
            len(parts) >= 3
            and parts[1] == "playground"
            and bool(TEMP_PLAYGROUND.fullmatch(parts[2]))
        )
    if len(parts) >= 2 and parts[0] == "Tables":
        table = parts[2] if parts[1] == "dbo" and len(parts) >= 3 else parts[1]
        return table in TEMP_TABLES
    return False


def pages(api, path):
    values = []
    seen = set()
    while path:
        if path in seen:
            raise RuntimeError("Fabric returned a repeated continuation URI")
        seen.add(path)
        page = api.request("GET", path).json()
        values.extend(page["value"])
        path = page.get("continuationUri")
    return values


def quiesce_jobs(api, workspace_id, items):
    pending = []
    for item in items:
        job_type = JOB_TYPES.get(item["type"])
        if not job_type:
            continue
        root = f"/workspaces/{workspace_id}/items/{item['id']}"
        schedules = f"{root}/jobs/{job_type}/schedules"
        for schedule in pages(api, schedules):
            api.request("DELETE", f"{schedules}/{schedule['id']}")
        for job in pages(api, f"{root}/jobs/instances"):
            if job["status"] not in TERMINAL_JOB_STATES:
                path = f"{root}/jobs/instances/{job['id']}"
                try:
                    api.request("POST", f"{path}/cancel")
                except httpx.HTTPStatusError as error:
                    # Completion may win the cancellation race; verify below.
                    if error.response.status_code not in {400, 409}:
                        raise
                pending.append(path)
    for _ in range(12):
        pending = [
            path
            for path in pending
            if api.request("GET", path).json()["status"] not in TERMINAL_JOB_STATES
        ]
        if not pending:
            return
        api.sleep(5)
    raise TimeoutError("Interrupted item jobs did not stop; refusing fixture reset")


def livy_has_stopped(activity):
    state = (
        activity.get("livyState")
        or activity.get("state")
        or (activity.get("livyInfo") or {}).get("state")
        or (activity.get("fabricSessionStateInfo") or {}).get("state")
        or (activity.get("fabricBatchStateInfo") or {}).get("state")
        or activity.get("pluginState")
        or activity.get("schedulerState")
        or ""
    )
    return state.casefold() in LIVY_TERMINAL


def quiesce_livy(api, workspace_id, lakehouse_id):
    root = f"/workspaces/{workspace_id}/lakehouses/{lakehouse_id}/livyapi/versions/2023-12-01"
    for kind in ("sessions", "batches"):
        sessions = {}
        while True:
            payload = api.request(
                "GET",
                f"{root}/{kind}",
                params={"$skip": len(sessions), "$top": 100, "$count": "false"},
            ).json()
            batch = payload.get("items")
            if not isinstance(batch, list):
                raise RuntimeError("Livy returned an invalid activity page")
            if not batch:
                break
            for session in batch:
                session_id = str(UUID(session["id"]))
                if session_id in sessions:
                    raise RuntimeError("Livy pagination returned a repeated activity")
                sessions[session_id] = session
        pending = []
        for session_id, session in sessions.items():
            if livy_has_stopped(session):
                continue
            path = f"{root}/{kind}/{session_id}"
            try:
                api.request("DELETE", path)
            except httpx.HTTPStatusError as error:
                if error.response.status_code != 404:
                    raise
                continue
            pending.append(path)
        for _ in range(12):
            active = []
            for path in pending:
                try:
                    activity = api.request("GET", path).json()
                except httpx.HTTPStatusError as error:
                    if error.response.status_code != 404:
                        raise
                    continue
                if not livy_has_stopped(activity):
                    active.append(path)
            pending = active
            if not pending:
                break
            api.sleep(5)
        if pending:
            raise TimeoutError(
                "Interrupted Livy compute did not stop; refusing fixture reset"
            )


def clean_files(api, service, workspace_id, lakehouse_id):
    root = f"/workspaces/{workspace_id}/items/{lakehouse_id}/shortcuts"
    # Remove links via the shortcut API, never recursively through their target.
    all_links, remaining_links = set(), set()
    for shortcut in pages(api, root):
        path, name = shortcut["path"], shortcut["name"]
        link = relative_path(f"{path}/{name}")
        all_links.add(link)
        if scratch_path(link) or (
            path in {"Files", "Tables", "Tables/dbo"} and TEMP_SHORTCUT.fullmatch(name)
        ):
            api.request(
                "DELETE", f"{root}/{quote(path, safe='/')}/{quote(name, safe='')}"
            )
        else:
            remaining_links.add(link)
    filesystem = service.get_file_system_client(workspace_id)
    # Only descend into known containers, and never into a schema/folder shortcut.
    for parent in ("Files", "Files/playground", "Tables", "Tables/dbo"):
        if any(inside(parent, link) for link in remaining_links):
            continue
        for entry in directory_entries(filesystem, f"{lakehouse_id}/{parent}"):
            path = entry.name[len(lakehouse_id) + 1 :]
            if not scratch_path(path):
                continue
            # Do not assume that removal of a shortcut is instantly visible to
            # OneLake. Reap any containing scratch directory on the next pass.
            if any(inside(path, link) or inside(link, path) for link in all_links):
                continue
            print(f"Removing disposable OneLake path: {entry.name}", flush=True)
            try:
                if entry.is_directory:
                    filesystem.get_directory_client(entry.name).delete_directory()
                else:
                    filesystem.get_file_client(entry.name).delete_file()
            except ResourceNotFoundError:
                pass  # A deleted shortcut or a concurrent test finalizer removed it.


def clean_sql(api, credential, workspace_id, item):
    kind = item["type"]
    route = "warehouses" if kind == "Warehouse" else "sqlDatabases"
    properties = api.request(
        "GET", f"/workspaces/{workspace_id}/{route}/{item['id']}"
    ).json()["properties"]
    if not properties.get("connectionString"):
        return  # An interrupted first creation has no SQL fixture to reset yet.
    database = properties.get("databaseName", item["displayName"])
    connection_string, attributes = _odbc_connection_settings(
        properties["connectionString"],
        database,
        credential.get_token(SQL_AUDIENCE).token,
    )
    connection = pyodbc.connect(
        connection_string, attrs_before=attributes, autocommit=True
    )
    try:
        connection.timeout = 30
        cursor = connection.cursor()
        tables = [
            row[0]
            for row in cursor.execute(
                "SELECT name FROM sys.tables WHERE schema_id = SCHEMA_ID('dbo')"
            ).fetchall()
        ]
        for table in tables:
            if TEMP_SQL.fullmatch(table):
                cursor.execute(f"DROP TABLE [dbo].[{table}]")
        if "fabricqueryr_graphql" in tables:
            cursor.execute("DELETE FROM dbo.fabricqueryr_graphql WHERE id = -99")
    finally:
        connection.close()


def clean_kql(api, credential, workspace_id, item):
    properties = api.get_kql_database(workspace_id, item["id"])["properties"]
    endpoint = properties.get("queryServiceUri")
    if not endpoint:
        return
    with KustoApi(credential) as kusto:
        result = kusto.execute_management(
            endpoint,
            item["displayName"],
            ".show tables | project TableName",
            max_attempts=3,
        )
        names = [
            row[0]
            for table in result.get("Tables", [])
            if table.get("TableName") != "QueryStatus"
            for row in table.get("Rows", [])
        ]
        for name in names:
            if isinstance(name, str) and TEMP_KQL.fullmatch(name):
                kusto.execute_management(
                    endpoint,
                    item["displayName"],
                    f".drop table {name} ifexists",
                    max_attempts=3,
                )
        if "fabricqueryr_ingestion" in names:
            kusto.execute_management(
                endpoint, item["displayName"], INGESTION_TABLE_COMMAND, max_attempts=3
            )


def clean_workspace(api, credential, service, workspace_id, *, scratch=True, sql=True):
    """Caller must validate workspace ownership before calling this function."""
    items = api.list_items(workspace_id)
    quiesce_jobs(api, workspace_id, items)
    lakehouses = [
        i for i in items if i["type"] == "Lakehouse" and i["displayName"] in LAKEHOUSES
    ]
    # Stop every writer before deleting any data, including cross-Lakehouse jobs.
    for item in lakehouses:
        quiesce_livy(api, workspace_id, item["id"])
    if not scratch:
        return
    for item in lakehouses:
        clean_files(api, service, workspace_id, item["id"])
    for item in items:
        if item["type"] == "Notebook" and TEMP_NOTEBOOK.fullmatch(item["displayName"]):
            complete_operation(
                api,
                api.request("DELETE", f"/workspaces/{workspace_id}/items/{item['id']}"),
                "Delete interrupted probe",
            )
        elif (
            sql
            and item["type"] in {"Warehouse", "SQLDatabase"}
            and item["displayName"]
            in {
                "TestWarehouse",
                "TestSQLDatabase",
            }
        ):
            clean_sql(api, credential, workspace_id, item)
        elif item["type"] == "KQLDatabase" and item["displayName"] == "TestKQLDatabase":
            clean_kql(api, credential, workspace_id, item)
