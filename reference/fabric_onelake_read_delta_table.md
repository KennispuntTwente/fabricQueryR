# Read a Delta table from OneLake

Loads a Lakehouse or compatible Warehouse table into R. By default the
result is a tibble; you can select columns, preview a limited number of
rows, read an earlier table version, or return an Arrow stream for
larger results

## Usage

``` r
fabric_onelake_read_delta_table(
  table_path,
  workspace_name,
  lakehouse_name,
  schema = NULL,
  item_type = NULL,
  tenant_id = Sys.getenv("FABRICQUERYR_TENANT_ID"),
  client_id = Sys.getenv("FABRICQUERYR_CLIENT_ID", unset =
    "04b07795-8ddb-461a-bbee-02f9e1bf7b46"),
  token = NULL,
  auth_args = list(),
  version = NULL,
  verbose = TRUE,
  dfs_base = "https://onelake.dfs.fabric.microsoft.com",
  columns = NULL,
  limit = NULL,
  result = c("tibble", "arrow_stream"),
  api_base = NULL
)
```

## Arguments

- table_path:

  Table name. Supply its schema separately when needed

- workspace_name:

  Workspace name, ID, or an object returned by
  [`fabric_workspaces()`](https://kennispunttwente.github.io/fabricQueryR/reference/fabric_workspaces.md)

- lakehouse_name:

  Lakehouse name, ID, or discovery object. Compatible Warehouse and
  mirrored database items are also accepted

- schema:

  Schema containing the table, or `NULL`. Warehouses and mirrored
  databases default to `"dbo"` when discovery provides no default. Use
  `""` for a physical table directly below `Tables/` without a schema
  directory. For a Lakehouse name, GUID or lightweight object, the
  reader looks up the default through Fabric. With a fixed OneLake
  token, specify the schema or use a detailed Lakehouse.

- item_type:

  `"Lakehouse"`, `"Warehouse"`, `"MirroredDatabase"`, or `NULL`. Usually
  inferred; specify it only when using an item name without a type
  suffix

- tenant_id:

  Microsoft Entra tenant ID. Defaults to `FABRICQUERYR_TENANT_ID`

- client_id:

  Microsoft Entra application/client ID. Defaults to
  `FABRICQUERYR_CLIENT_ID`, then the Azure CLI application ID

- token:

  Optional access token or token-provider function. Most users can leave
  this as `NULL` and let 'fabricQueryR' sign in

- auth_args:

  Extra sign-in options passed to
  [`AzureAuth::get_azure_token()`](https://rdrr.io/pkg/AzureAuth/man/get_azure_token.html)

- version:

  Specific table version to read, or `NULL` for the latest

- verbose:

  Whether to show authentication and read progress

- dfs_base:

  Microsoft Fabric OneLake service address. By default, the
  workspace-specific address is used when available. Only OneLake hosts
  are supported, even when you supply `token`.

- columns:

  Column names to return, or `NULL` for all columns

- limit:

  Maximum number of rows to return, or `NULL` for all rows

- result:

  `"tibble"` (the default) or `"arrow_stream"` for batch processing

- api_base:

  Optional Fabric API address for the default schema lookup.

## Value

A tibble, or a disk-backed, lazy, single-use Arrow stream when
`result = "arrow_stream"`. Explicitly release that stream, or close an
'arrow' reader that takes ownership of it, to delete its temporary file

## Basic use

Supply the table name, workspace, and Lakehouse. Names, IDs, and
discovery records are accepted. If the Lakehouse uses schemas, pass the
schema name separately. The function otherwise reads the latest version
and all columns and rows into a tibble

Use `columns` to keep only the fields you need, `limit` for a quick
preview, and `version` to read an earlier version. A row limit does not
guarantee which rows are selected

## Large and nested results

For a large table, or one containing nested data, set
`result = "arrow_stream"` to process rows in batches instead of
collecting them all into R memory. The stream is disk-backed and can be
read only once, so enough temporary disk space must be available for the
selected data. Release the stream deterministically when finished: call
`stream[["release"]]()` when using 'nanoarrow' directly, or call
`reader$Close()` after `arrow::as_record_batch_reader(stream)`. Do not
rely on garbage collection to delete the staged file, particularly on
Windows

A refreshable credential retries the entire read once after an
authentication failure, including a failure while spooling an Arrow
stream. Partial local output is discarded before retrying. Each attempt
uses one token for its complete scan; credentials are not continuously
replaced during long scans.

## Column types

Common dates, timestamps, numbers, text, and logical values are
converted to practical R types. Values that R cannot represent exactly,
including decimal and 64-bit integer values, are returned as character
data when collecting a tibble. Nested columns require an Arrow stream.
The complete mapping is:

|  |  |  |
|----|----|----|
| Delta/Arrow source | Arrow stream result | Tibble result |
| Decimal (any precision/scale) | UTF-8 text | character |
| Large UTF-8 / large binary | original large-offset type | character / blob list-column |
| UTF-8 / binary views | UTF-8 / binary with 32-bit offsets | character / blob list-column |
| List views / large-list views | list / large list | rejected as nested |
| Large list | original large-offset list | rejected as nested |
| Signed/unsigned 64-bit integer | original integer type | exact character |
| Signed 32-bit integer | original integer type | double |
| Timestamp without timezone | original Arrow timestamp | character |
| Timestamp with timezone | original Arrow timestamp | UTC `POSIXct` |
| Date, Boolean, floating point, smaller integers, UTF-8, binary | corresponding Arrow scalar | corresponding R scalar type from 'nanoarrow' |
| Struct, map, list, extension/Variant | corresponding normalized Arrow type when supported | rejected; request an Arrow stream |

Decimal text retains its scale and digits. Arrow view types are
normalized for R compatibility; ordinary large-offset types retain their
offsets

## Permissions and supported tables

Direct reads require OneLake data access; item `Read` permission by
itself is not enough. The caller needs `ReadAll` or a suitable OneLake
security role, and the tenant setting for external OneLake apps must be
enabled. Callers restricted by row- or column-level security must use a
supported Fabric engine instead. See the [Fabric permission
model](https://learn.microsoft.com/en-us/fabric/security/permission-model)
and [OneLake tenant
settings](https://learn.microsoft.com/en-us/fabric/admin/service-admin-portal-onelake)

This function uses the Python
[deltalake](https://pypi.org/project/deltalake/) reader through
'reticulate'. Use Python 3.11 or newer for new installations. Existing
Python 3.10 environments can still read ordinary paths. Paths with
spaces or other characters that need URL encoding require 'deltalake'
1.7.0 or newer. Inspect the managed environment requirements with
[`fabric_delta_config()`](https://kennispunttwente.github.io/fabricQueryR/reference/fabric_delta_config.md),
or call `fabric_delta_config(initialize = TRUE)` to initialize the
runtime. 'reticulate' can download a managed environment on first use;
an already initialized custom environment must provide the required
packages itself.

Some newer Delta features, including Type Widening, V2 Checkpoints, and
shredded Fabric Variant, are not supported by that reader. The reader
can query an unshredded Variant table only when `columns` explicitly
excludes every top-level column containing Variant values. It otherwise
returns Variant's physical binary storage instead of decoded logical
values, so this function rejects that projection. Use SQL or Spark
(Livy) for Variant values or when the function reports another
unsupported table feature

Compatible Warehouse tables can also be read through their published
Delta logs. If the reader cannot open a Warehouse table, use
[`fabric_sql_query()`](https://kennispunttwente.github.io/fabricQueryR/reference/fabric_sql_query.md)

## Examples

``` r
if (FALSE) { # \dontrun{
# Discover a Lakehouse and one of its Delta tables
workspace <- fabric_workspaces()[[1L]]
lakehouse <- fabric_lakehouses(workspace)[[1L]]
tables <- fabric_lakehouse_tables(lakehouse)
table <- tables[1L, ]

# Read the discovered table into a tibble
rows <- fabric_lakehouse_read_table(
  lakehouse = lakehouse,
  table = table
)

# Stream the same table when it may not fit in R memory
row_count <- local({
  stream <- fabric_lakehouse_read_table(
    lakehouse = lakehouse,
    table = table,
    result = "arrow_stream"
  )
  on.exit(nanoarrow::nanoarrow_pointer_release(stream), add = TRUE)
  reader <- arrow::as_record_batch_reader(stream)
  on.exit(reader$Close(), add = TRUE, after = FALSE)
  count <- 0
  repeat {
    batch <- reader$read_next_batch()
    if (is.null(batch)) break
    count <- count + batch$num_rows
  }
  count
})
} # }
```
