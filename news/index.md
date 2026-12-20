# Changelog

## fabricQueryR 1.1.0

### Spark

- Livy checks the exact session, statement, and batch IDs when
  connecting to a run or updating it. A high-concurrency session also
  keeps its original Spark session and REPL once Fabric assigns them.
  Queries wait until Fabric reports both together and release the new
  session if startup fails.

- [`fabric_livy_query()`](https://kennispunttwente.github.io/fabricQueryR/reference/fabric_livy_query.md)
  and `$livy_query()` on `FabricLakehouse` objects accept
  `high_concurrency = TRUE` to share Spark compute with other workloads.
  Use `session_tag` to help Fabric group related queries.

- `FabricLakehouse` methods `$livy_query()`, `$livy_session()`, and
  `$livy_batch_submit()` accept a `livy_url` copied from Lakehouse
  settings. This overrides the discovered endpoint and keeps the same
  sign-in.

- [`fabric_livy_query()`](https://kennispunttwente.github.io/fabricQueryR/reference/fabric_livy_query.md)
  keeps ordinary JSON fields from PySpark, SparkR, and Scala even when
  the result looks like a Spark SQL table. You can tell nested arrays
  from single values, empty arrays from empty objects, and missing
  records from records with missing fields. Arrays of missing values
  also keep their length on R 4.1 to 4.3.

- Spark SQL keeps nested decimals and large IDs exact when Livy
  describes the column types as text. This includes decimals in fields
  named `schema` or `values` and columns reported as `NUMERIC` or `DEC`.
  Alternative Spark type names also give the same R types for integers,
  floats and timestamps.

- Both Livy table formats now raise an error when Spark reports a
  truncated result. You can inspect the rows it returned in
  `partial_data`.

### Jobs and schedules

- [`fabric_job_run()`](https://kennispunttwente.github.io/fabricQueryR/reference/fabric_job_run.md)
  now catches infinite dates and duplicate fields in parameter records
  before a job can start with the wrong inputs.

- Scheduling examples use a future start and leave the schedule disabled
  for review so the notebook won’t run immediately.

- Jobs, refreshes, and long-running operations check the workspace and
  item in returned links. Jobs and refreshes also check that the link
  identifies the run. Check history before retrying an accepted
  submission.

- Jobs, refreshes and long-running operations now keep the correct UTC
  time when a timestamp ends in spaces and flag unexpected trailing
  text.

- [`fabric_job_status()`](https://kennispunttwente.github.io/fabricQueryR/reference/fabric_job_run.md)
  can now look up a data pipeline run by ID without you having to know
  which Fabric API started it.

- [`fabric_job_run()`](https://kennispunttwente.github.io/fabricQueryR/reference/fabric_job_run.md)
  can now find a notebook run in the job history when Fabric lists it as
  `Execute` and leaves the run ID out of its reply. It excludes earlier
  runs and checks the workspace and item so you won’t accidentally
  monitor or cancel another run. If Fabric gives no way to identify the
  new run, it tells you immediately.

- When you create or list schedules, the package checks the returned IDs
  and job types to help prevent changes to the wrong schedule.

- `FabricSemanticModel` objects now catch workspace mix-ups before you
  query or refresh a model. Refresh history requires the exact request
  ID so you can track the right refresh.

- [`fabric_pbi_refresh()`](https://kennispunttwente.github.io/fabricQueryR/reference/fabric_pbi_refresh.md)
  now targets the requested tables and partitions when you supply a list
  of one-row data frames. It also converts local `POSIXlt` times to UTC
  so an incremental refresh near midnight uses the right day.

- Deleting a schedule or shortcut and cancelling a refresh now report a
  missing parent item so you can check the target before assuming
  success.

- [`fabric_job_schedule_config()`](https://kennispunttwente.github.io/fabricQueryR/reference/fabric_job_schedule_config.md)
  now sends start and end times in the schedule’s time zone. Previously,
  a non-UTC schedule could miss its run because Fabric interpreted UTC
  boundaries as local times. Copying a schedule from Fabric also keeps
  its local start and end times, even when they end in `Z`. Start and
  end times that occur twice or are skipped during a clock change are
  rejected. For existing schedules, R warns and shows `NA` instead of
  guessing the UTC time.

### Discovery and connections

- You can use IDs and names from a named vector such as `ids["prod"]`
  without false mismatch errors in discovery, OneLake, Lakehouse loads,
  KQL, GraphQL, jobs, refreshes and shortcuts. This also works when you
  select a schema or SQL database to read a listed table.

- Table rows keep their source when you combine listings, drop the `raw`
  column, or use a raw OneLake record directly. Readers check the
  table’s source, name, and schema. SQL reads also check the server,
  port, and database you used to list the table, including any database
  override. To look up the same name elsewhere, pass `row$name` and the
  desired schema.

- Discovery, catalog searches, and jobs started by name now match field
  names exactly so similarly named fields can’t redirect a connection or
  run.

- KQL checks the database and table before using a returned schema.
  Ingestion handles retain the submitting item’s IDs. Resetting R’s
  random seed no longer repeats generated source IDs, and nested source
  records must have one row.

- [`fabric_catalog_search()`](https://kennispunttwente.github.io/fabricQueryR/reference/fabric_catalog_search.md)
  skips table entries and returns the workspaces and items it finds. It
  preserves workspace-specific addresses and adds Livy and GraphQL
  endpoints so you can use `FabricLakehouse` and `FabricGraphQLApi`
  results directly.
  [`fabric_item()`](https://kennispunttwente.github.io/fabricQueryR/reference/fabric_item.md)
  uses the workspace’s current private address when refreshing an item
  and keeps the previous address if none is supplied. After a rename, it
  uses the workspace’s current name in the semantic model’s connection
  string. It also recognizes My Workspace when you request the item’s
  default identity.

- [`fabric_catalog_search()`](https://kennispunttwente.github.io/fabricQueryR/reference/fabric_catalog_search.md)
  checks the number and length of item types before sending a search.
  The help shows how to limit results to one workspace with
  `Hierarchy/Workspace/Id`.

- [`fabric_sql_connection_info()`](https://kennispunttwente.github.io/fabricQueryR/reference/fabric_sql_connection_info.md)
  and KQL functions such as
  [`fabric_kql_query()`](https://kennispunttwente.github.io/fabricQueryR/reference/fabric_kql_query.md)
  and
  [`fabric_kql_ingest()`](https://kennispunttwente.github.io/fabricQueryR/reference/fabric_kql_ingest.md)
  point to `$details()` or `fabric_item(detail = TRUE)` when a
  discovered item lacks the endpoint needed to connect.

- Item records accept both `workspaceId` and `workspace_id`. Conflicting
  workspace IDs now stop the operation, including when one is in the
  item’s properties or the supplied workspace record.

- The package now reads Fabric responses by exact field name so a
  similarly named field can’t stand in for a missing one.

- [`fabric_items()`](https://kennispunttwente.github.io/fabricQueryR/reference/fabric_items.md),
  [`fabric_item()`](https://kennispunttwente.github.io/fabricQueryR/reference/fabric_item.md),
  and `$details()` clear stale discovery errors when a retry succeeds
  and report the latest error when it fails. Discovery, jobs, and
  Lakehouse loads reject conflicting details so a run or write can’t end
  up in the wrong workspace, item, or schema. Refreshing an item with
  [`fabric_item()`](https://kennispunttwente.github.io/fabricQueryR/reference/fabric_item.md)
  also updates Eventhouse database lists and removes outdated connection
  details so a later query doesn’t use an old address or database.

- [`fabric_pbi_dax_query()`](https://kennispunttwente.github.io/fabricQueryR/reference/fabric_pbi_dax_query.md),
  [`fabric_pbi_refresh()`](https://kennispunttwente.github.io/fabricQueryR/reference/fabric_pbi_refresh.md),
  and `$details()` work with `FabricSemanticModel` objects in My
  Workspace. For queries and refreshes, use `my_workspace = TRUE` when
  discovery omits the workspace type. Power BI checks names and IDs and
  flags conflicting workspace types so queries and refreshes go to the
  intended model.

- `FabricLakehouse`, `FabricWarehouse`, `FabricWarehouseSnapshot`, and
  `FabricMirroredDatabase` objects use the database named in the SQL
  connection string, even over a private connection. A snapshot keeps
  its own database when it shares a server with the live Warehouse. SQL
  connections reject conflicting details in a record so a stale database
  name can’t redirect a query or write. Listing tables and views and
  reading a selected table now honor an explicit `database` or `port`
  when the item’s connection details disagree.

- [`fabric_sql_query()`](https://kennispunttwente.github.io/fabricQueryR/reference/fabric_sql_query.md)
  prepares long queries with parameters faster and accepts an empty
  parameter list when a generated query has no filters to bind.

- [`fabric_kql_query()`](https://kennispunttwente.github.io/fabricQueryR/reference/fabric_kql_query.md)
  preserves all digits and trailing zeros in decimal columns, even when
  Fabric returns them as numbers. KQL and Spark SQL queries keep large
  integer IDs exact and flag fractional values in integer columns. This
  also applies to IDs nested in Spark arrays, maps, and structs.

- KQL now reads results sent in parts even when the response omits the
  part labels. Unrecognized parts raise an error so rows aren’t skipped.
  If Kusto reports a failure in a status table, you get an error with
  the rows received so far in `partial_data`. KQL also applies time zone
  offsets when converting timestamps to UTC and rejects unexpected text
  after a timestamp.

- KQL ingestion catches invalid dates and time zone offsets before
  upload and flags incomplete or malformed timestamps when checking
  progress.

- [`fabric_kql_write_table()`](https://kennispunttwente.github.io/fabricQueryR/reference/fabric_kql_write_table.md)
  checks staging settings and column names before creating a table so an
  invalid write doesn’t leave an empty table. When staging in OneLake,
  each write reserves a new folder so cleanup leaves existing files
  alone. If Kusto reports files that can’t be matched to the upload,
  invalid counts, or conflicting results, the staged files stay
  available for review.

- KQL functions now catch conflicting database names and cluster
  addresses before you read, export, or write data in the wrong place.
  Writes also check that the schema lookup and upload use the same
  cluster. A table selected with
  [`fabric_kql_tables()`](https://kennispunttwente.github.io/fabricQueryR/reference/fabric_kql_tables.md)
  stays tied to its source even when two databases share a name or you
  convert the row to a list. Accented letters now count as one character
  each toward Kusto’s name length limit.

- KQL rejects leading and trailing spaces in table and column names so a
  typo can’t silently select a different table or column.

- `fabric_pbi_dax_query(api = "arrow")` keeps milliseconds so you can
  tell events within the same second apart. CSV and Parquet files keep
  that precision even if you first convert the stream to an Arrow reader
  or table or save and reopen an Arrow file. The query also keeps
  `-2147483648` distinct from missing values, even when all other
  numbers in the column are small.

- [`fabric_pbi_dax_query()`](https://kennispunttwente.github.io/fabricQueryR/reference/fabric_pbi_dax_query.md)
  and
  [`fabric_graphql_collect()`](https://kennispunttwente.github.io/fabricQueryR/reference/fabric_graphql_collect.md)
  convert large JSON results to tibbles faster. DAX queries also keep
  large whole numbers exact when Power BI sends them with trailing
  decimal zeros or in scientific notation.

- [`fabric_pbi_dax_query()`](https://kennispunttwente.github.io/fabricQueryR/reference/fabric_pbi_dax_query.md)
  now flags malformed JSON results that could otherwise look empty or
  repeat rows.

- The DAX guide explains how to check for missing rows when Power BI
  reaches its 15 MB limit for JSON results.

- [`fabric_graphql_collect()`](https://kennispunttwente.github.io/fabricQueryR/reference/fabric_graphql_collect.md)
  now flags a path to a single object so its fields don’t end up as
  separate rows. If the last page contains only errors, you can still
  recover earlier rows from `partial_data`.

- [`fabric_function_invoke()`](https://kennispunttwente.github.io/fabricQueryR/reference/fabric_function_invoke.md)
  reports the HTTP error even when Fabric sends an empty response, so
  you can identify sign-in and permission problems. It also rejects
  infinite values and `NaN` so they can’t reach a function as missing
  inputs.

- Fabric errors keep their original diagnostics even when R treats
  warnings about partial name matches as errors.

### JSON results

- KQL and Livy reject malformed table rows so values can’t end up under
  the wrong column names.

- [`fabric_graphql_collect()`](https://kennispunttwente.github.io/fabricQueryR/reference/fabric_graphql_collect.md)
  keeps earlier rows in `partial_data` when a later page fails, even if
  you supply the field path as a named vector.

- Combining GraphQL results no longer reports the first result’s
  pagination and errors as if they applied to all rows.

- GraphQL and Livy keep missing records distinct from records with
  missing fields when you filter or reorder rows, including in groups
  and nested Livy results. Grouped GraphQL rows also keep their errors
  and completion status. Joins no longer mark unrelated rows as missing.

- Long text in a result no longer causes later IDs and decimal values to
  lose digits.

- File names and URLs in JSON results stay as text. Reading a result no
  longer opens the file or contacts the URL.

- JSON results containing a NUL character now raise an error so you
  don’t lose the rest of the text.

### OneLake

- Delta reads now find folders with spaces or accented characters in
  their names. If you manage your own Python environment, use Python
  3.11 or newer with `deltalake` 1.7.0 or newer for these paths.

- Warehouse writes now check that `COPY INTO` supports your Parquet
  compression before uploading any files.

- [`fabric_onelake_write_file()`](https://kennispunttwente.github.io/fabricQueryR/reference/fabric_onelake_object_files.md)
  can write UTC timestamps to CSV on Windows without a time zone
  database. It also rejects missing value markers that could split a CSV
  row or add an extra column.

- To prevent accidental overwrites, Lakehouse and Warehouse writes now
  require a single write mode. Shortcuts also require a single conflict
  policy. When creating a shortcut, you now get an error if Fabric
  reports a different connection, OneLake item, storage account, bucket,
  table or folder. File paths and shortcut names are checked with their
  original case. For ADLS Gen2, Azure Blob Storage, and OneDrive or
  SharePoint shortcuts, include the container in `subpath` so Fabric can
  locate the folder.

- Lakehouse reads, loads, and writes now use the same default schema
  whether you supply a name, ID, or lightweight discovery result, even
  after converting the result to a list or a single-row data frame.
  Conflicting defaults stop the operation so you can’t read one table
  and overwrite another. You can also mix names and IDs when reading a
  listed table or choosing a schema. With a fixed OneLake token, use
  both IDs and supply the schema, or pass a detailed Lakehouse. In
  Lakehouses without schemas, listed tables and shortcuts open directly
  under `Tables/`, even when the catalog lists them under `dbo`. You can
  also select an empty schema from a named vector such as
  `schemas["prod"]` to read directly from `Tables/`.

- Table reads and lookups now catch selections from another Lakehouse,
  Warehouse, or mirrored database, even when both have a table with the
  same name. This also works with `$sql_read_table()` and rows converted
  to lists. Lakehouse reads keep a shortcut’s local name even when
  another table shares the name of its target. Listings no longer borrow
  a same-named table’s location from another schema.

- [`fabric_warehouse_read_table()`](https://kennispunttwente.github.io/fabricQueryR/reference/fabric_warehouse_read_table.md)
  uses the schema in raw OneLake table records so it doesn’t read a
  same-named table in `dbo`.

- Lakehouse loads and jobs keep the item’s private address when the
  workspace you supply has no address of its own. Lakehouse reads and
  writes also keep the private OneLake address found when looking up a
  workspace by name. Mirrored database reads use the workspace’s current
  address even if the database still has an older one. Conflicting
  addresses within a record now raise an error so discovery and file
  operations can’t silently use different endpoints.

- If a Lakehouse write loses its connection, the error now helps you
  check the outcome before retrying an append, so you can avoid
  duplicate rows.

- Table listings with `detail = TRUE` use the latest column information.
  Lookups and listings keep the requested schema even if the response
  includes a similarly named field. OneLake lookups and existence checks
  flag conflicting results so a table in another schema or catalog can’t
  be mistaken for yours.

- [`fabric_onelake_delete()`](https://kennispunttwente.github.io/fabricQueryR/reference/fabric_onelake_files.md)
  no longer retries a deletion after a lost response, so it won’t delete
  a new file created at the same path.

- [`fabric_onelake_download()`](https://kennispunttwente.github.io/fabricQueryR/reference/fabric_onelake_files.md)
  rejects incomplete responses before they can replace an existing file.
  On Windows it retries saving if the file is briefly locked. If saving
  fails, the error explains when you need to download it again.

- [`fabric_onelake_read_file()`](https://kennispunttwente.github.io/fabricQueryR/reference/fabric_onelake_object_files.md)
  reads Arrow IPC files without deprecation warnings from newer versions
  of Arrow.

- Loading ‘fabricQueryR’ leaves your Python environment unchanged.
  Python setup now waits until you read a Delta table or call
  `fabric_delta_config(initialize = TRUE)`. Setup also explains how to
  update the Python ‘deltalake’ package if it lacks the required reader.

### Authentication

- [`fabric_sql_connect()`](https://kennispunttwente.github.io/fabricQueryR/reference/fabric_sql_connect.md)
  and
  [`fabric_sql_query()`](https://kennispunttwente.github.io/fabricQueryR/reference/fabric_sql_query.md)
  require an explicit token or token callback for custom hosts. OneLake
  reads still require a Microsoft Fabric OneLake address, even with an
  explicit token.

- `$sql_connect()`, `$sql_query()`, and `$livy_query()` honor an
  explicit `access_token` even when the discovered item already has a
  credential.

- `$ingestion_status()` and `$ingestion_wait()` on `FabricEventhouse`
  and `FabricKqlDatabase` reuse the credential from the ingestion
  request, so monitoring works with the same identity. They also catch
  mix-ups before you check an ingestion in a different database or
  Eventhouse.

- Redacted errors also omit calls from the script that ran them, keeping
  sensitive arguments out of error reports.

## fabricQueryR 1.0.1

CRAN release: 2026-09-30

- Fix a GraphQL numeric round-trip test on R builds without long-double
  support (CRAN’s `noLD` check). Package behavior is unchanged.

## fabricQueryR 1.0.0

CRAN release: 2026-09-24

### Breaking changes

- [`fabric_onelake_read_delta_table()`](https://kennispunttwente.github.io/fabricQueryR/reference/fabric_onelake_read_delta_table.md)
  now uses the optional Python ‘deltalake’ reader through ‘reticulate’.
  The `dest_dir` argument has been removed. Remove this argument from
  existing calls; use `columns` and `limit` to restrict a read, or
  `result = "arrow_stream"` to consume batches. Tables using unsupported
  Delta features should be read through SQL or Spark instead.

### New

- Discovery functions find the Fabric workspaces and items available to
  the signed-in user or application. Use
  [`fabric_workspaces()`](https://kennispunttwente.github.io/fabricQueryR/reference/fabric_workspaces.md)
  and
  [`fabric_items()`](https://kennispunttwente.github.io/fabricQueryR/reference/fabric_items.md)
  for general discovery, or typed helpers such as
  [`fabric_lakehouses()`](https://kennispunttwente.github.io/fabricQueryR/reference/fabric_typed_items.md)
  and
  [`fabric_semantic_models()`](https://kennispunttwente.github.io/fabricQueryR/reference/fabric_typed_items.md)
  to find a specific kind of item. Discovery results are read-only R6
  objects that include every service field, reuse the discovery
  credential, and provide type-specific methods for workspaces, SQL
  items, Lakehouses, Warehouses, mirrored databases, Eventhouses, KQL
  databases, GraphQL APIs, semantic models, and runnable jobs. Semantic
  models and runnable jobs expose status, wait, and cancellation
  methods; KQL items expose status and wait methods for asynchronous
  ingestion. Discovered resources can be passed directly to other
  ‘fabricQueryR’ functions, avoiding copied IDs and endpoints in most
  workflows. Use `$as_list()`,
  [`as.list()`](https://rdrr.io/r/base/list.html), or `output = "list"`
  when a plain record is specifically required.

- [`fabric_livy_session()`](https://kennispunttwente.github.io/fabricQueryR/reference/fabric_livy_session.md)
  and
  [`fabric_livy_batch_submit()`](https://kennispunttwente.github.io/fabricQueryR/reference/fabric_livy_batch_submit.md)
  add reusable Spark sessions and standalone batch jobs.
  [`fabric_livy_query()`](https://kennispunttwente.github.io/fabricQueryR/reference/fabric_livy_query.md)
  is the simplest option for running one piece of Spark code.

- [`fabric_onelake_read_file()`](https://kennispunttwente.github.io/fabricQueryR/reference/fabric_onelake_object_files.md),
  [`fabric_onelake_write_file()`](https://kennispunttwente.github.io/fabricQueryR/reference/fabric_onelake_object_files.md),
  [`fabric_onelake_download()`](https://kennispunttwente.github.io/fabricQueryR/reference/fabric_onelake_files.md),
  and
  [`fabric_onelake_upload()`](https://kennispunttwente.github.io/fabricQueryR/reference/fabric_onelake_files.md)
  move files and Parquet, CSV, or Arrow data between R, local storage,
  and OneLake.
  [`fabric_onelake_list()`](https://kennispunttwente.github.io/fabricQueryR/reference/fabric_onelake_files.md),
  [`fabric_onelake_metadata()`](https://kennispunttwente.github.io/fabricQueryR/reference/fabric_onelake_files.md),
  and
  [`fabric_onelake_delete()`](https://kennispunttwente.github.io/fabricQueryR/reference/fabric_onelake_files.md)
  list, inspect, and delete files.

- [`fabric_lakehouse_schemas()`](https://kennispunttwente.github.io/fabricQueryR/reference/fabric_onelake_catalog.md),
  [`fabric_lakehouse_table()`](https://kennispunttwente.github.io/fabricQueryR/reference/fabric_onelake_catalog.md),
  [`fabric_lakehouse_tables()`](https://kennispunttwente.github.io/fabricQueryR/reference/fabric_lakehouse_tables.md),
  [`fabric_lakehouse_read_table()`](https://kennispunttwente.github.io/fabricQueryR/reference/fabric_lakehouse_read_table.md),
  [`fabric_lakehouse_load_table()`](https://kennispunttwente.github.io/fabricQueryR/reference/fabric_lakehouse_tables.md),
  and
  [`fabric_lakehouse_write_table()`](https://kennispunttwente.github.io/fabricQueryR/reference/fabric_lakehouse_tables.md)
  discover Lakehouse schemas and tables, read them, load CSV or Parquet
  files, and write data frames or Arrow data. Both ordinary and
  schema-enabled Lakehouses are supported.

- [`fabric_warehouse_schemas()`](https://kennispunttwente.github.io/fabricQueryR/reference/fabric_onelake_catalog.md),
  [`fabric_warehouse_table()`](https://kennispunttwente.github.io/fabricQueryR/reference/fabric_onelake_catalog.md),
  [`fabric_warehouse_tables()`](https://kennispunttwente.github.io/fabricQueryR/reference/fabric_warehouse_tables.md),
  [`fabric_warehouse_read_table()`](https://kennispunttwente.github.io/fabricQueryR/reference/fabric_warehouse_read_table.md),
  and
  [`fabric_warehouse_write_table()`](https://kennispunttwente.github.io/fabricQueryR/reference/fabric_warehouse_write_table.md)
  discover schemas and tables, read them, and bulk-write Warehouse
  tables using data frames or Arrow data. Tables can be created,
  appended to, overwritten, or recreated as requested.

- [`fabric_mirrored_databases()`](https://kennispunttwente.github.io/fabricQueryR/reference/fabric_typed_items.md)
  and the `fabric_mirrored_database_*()` helpers discover mirrored
  databases and inspect or read their OneLake Delta tables. Discovered
  records also work with the generic SQL helpers through each mirrored
  database’s read-only SQL analytics endpoint.

- [`fabric_kql_tables()`](https://kennispunttwente.github.io/fabricQueryR/reference/fabric_kql_tables.md),
  [`fabric_kql_query()`](https://kennispunttwente.github.io/fabricQueryR/reference/fabric_kql_query.md),
  and
  [`fabric_kql_read_table()`](https://kennispunttwente.github.io/fabricQueryR/reference/fabric_kql_read_table.md)
  discover Eventhouse tables and bring query or table results into R as
  typed R objects.

- [`fabric_kql_ingest()`](https://kennispunttwente.github.io/fabricQueryR/reference/fabric_kql_ingest.md),
  [`fabric_kql_write_table()`](https://kennispunttwente.github.io/fabricQueryR/reference/fabric_kql_write_table.md),
  and
  [`fabric_kql_export()`](https://kennispunttwente.github.io/fabricQueryR/reference/fabric_kql_export.md)
  load existing files or R and Arrow data into Eventhouse, monitor the
  load, and export large query results to OneLake or other supported
  storage. A destination table can be created when needed.

- `fabric_graphql_*()` functions query a Fabric API for GraphQL, inspect
  its schema, work through paginated results, and collect the result
  into tidy R objects.

- [`fabric_function_invoke()`](https://kennispunttwente.github.io/fabricQueryR/reference/fabric_function_invoke.md)
  calls published Fabric User Data Functions from R.

- [`fabric_onelake_shortcuts()`](https://kennispunttwente.github.io/fabricQueryR/reference/fabric_onelake_shortcuts.md)
  and `fabric_onelake_shortcut_*()` functions inspect, create, update,
  and delete OneLake shortcuts, which link Fabric items to data stored
  elsewhere.

- `fabric_pbi_refresh_*()` functions start, monitor, wait for, cancel,
  and inspect the history of semantic-model refreshes.

- [`fabric_sql_connect()`](https://kennispunttwente.github.io/fabricQueryR/reference/fabric_sql_connect.md)
  and
  [`fabric_sql_query()`](https://kennispunttwente.github.io/fabricQueryR/reference/fabric_sql_query.md)
  support ODBC and ADBC connections, discovered SQL items, bound query
  parameters, and Arrow streams for larger results. SQL queries and
  Warehouse reads default to the driver’s numeric conversion for ODBC,
  with a once-per-session precision warning, and exact conversion for
  ADBC. Set `numeric_policy = "driver"` to explicitly accept driver
  conversion without the warning, or `numeric_policy = "exact"` to
  reject potentially lossy ODBC results.

- `fabric_job_*()` functions run, monitor, wait for, and cancel Fabric
  Notebooks, data pipelines, Spark job definitions, and other supported
  item jobs. They also inspect run history and manage recurring
  schedules.

- `fabric_operation_*()` functions resume, monitor, and retrieve the
  results of longer-running Fabric tasks such as Lakehouse loads.

### Changed

- Arrow streams from
  [`fabric_onelake_read_file()`](https://kennispunttwente.github.io/fabricQueryR/reference/fabric_onelake_object_files.md)
  and
  [`fabric_pbi_dax_query()`](https://kennispunttwente.github.io/fabricQueryR/reference/fabric_pbi_dax_query.md)
  release their temporary IPC files on Windows even when returned Arrow
  tables remain in use.

- Authenticated functions now consistently accept an ‘AzureAuth’ token,
  a bearer token, or a function that supplies refreshed tokens through
  `token`; `auth_args` controls ‘AzureAuth’ sign-in. The older
  `access_token` argument for SQL and Livy is deprecated.

- [`fabric_pbi_dax_query()`](https://kennispunttwente.github.io/fabricQueryR/reference/fabric_pbi_dax_query.md)
  now accepts discovered semantic models or direct IDs, can test results
  for a user under row-level security, and reports incomplete Power BI
  results instead of silently returning them. An optional Arrow mode
  provides typed tibbles or streams for models that support it. Both
  JSON and Arrow executions now expose a client-side HTTP `timeout`.
  Mixed JSON Whole Number columns preserve both signed 64-bit extrema
  exactly.

- [`fabric_onelake_read_delta_table()`](https://kennispunttwente.github.io/fabricQueryR/reference/fabric_onelake_read_delta_table.md)
  now reads current or historical Lakehouse and compatible Warehouse
  tables through an optional Python Delta reader. It supports selected
  columns, row limits, and Arrow streams for large or nested results,
  including through discovered workspace-private OneLake endpoints.

- [`fabric_livy_query()`](https://kennispunttwente.github.io/fabricQueryR/reference/fabric_livy_query.md)
  table results now follow the declared Spark schema and preserve large
  whole numbers and decimals exactly.

- [`fabric_livy_query()`](https://kennispunttwente.github.io/fabricQueryR/reference/fabric_livy_query.md)
  now bounds temporary-session cleanup with a separate deadline and
  reports both errors when statement execution and session deletion fail
  together.
