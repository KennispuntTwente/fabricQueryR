# Read a Microsoft Fabric Lakehouse table

Provides the symmetric read counterpart to
[`fabric_lakehouse_write_table()`](https://kennispunttwente.github.io/fabricQueryR/reference/fabric_lakehouse_tables.md).
It resolves a discovered Lakehouse object and table record, then
delegates to the authenticated OneLake Delta reader. Use
`result = "arrow_stream"` to keep a larger result out of R memory.

## Usage

``` r
fabric_lakehouse_read_table(
  lakehouse,
  table,
  workspace = NULL,
  schema = NULL,
  columns = NULL,
  limit = NULL,
  version = NULL,
  result = c("tibble", "arrow_stream"),
  verbose = TRUE,
  tenant_id = Sys.getenv("FABRICQUERYR_TENANT_ID"),
  client_id = Sys.getenv("FABRICQUERYR_CLIENT_ID", unset =
    "04b07795-8ddb-461a-bbee-02f9e1bf7b46"),
  token = NULL,
  auth_args = list(),
  dfs_base = "https://onelake.dfs.fabric.microsoft.com",
  api_base = NULL
)
```

## Arguments

- lakehouse:

  Lakehouse GUID, exact display name, or one Lakehouse object returned
  by
  [`fabric_lakehouses()`](https://kennispunttwente.github.io/fabricQueryR/reference/fabric_typed_items.md).
  A discovered object is recommended because it carries its workspace ID
  and default schema.

- table:

  Table name or one row returned by
  [`fabric_lakehouse_tables()`](https://kennispunttwente.github.io/fabricQueryR/reference/fabric_lakehouse_tables.md).
  A row must belong to this Lakehouse. With a fixed OneLake token, pass
  a discovered Lakehouse or both GUIDs for rows identified by GUIDs. To
  select the same name in another Lakehouse or schema, pass `row$name`
  and the desired `schema`.

- workspace:

  Workspace GUID, exact display name, or discovered workspace. Omit it
  when `lakehouse` is a discovered object containing `workspaceId`.

- schema:

  Optional schema. A listing row supplies its local table name and
  schema, even if a shortcut points to another table in this Lakehouse.
  For a name, GUID or lightweight Lakehouse, the reader looks up the
  default through Fabric. With a fixed OneLake token, supply the schema,
  use `""` for a table directly under `Tables/`, or pass a detailed
  Lakehouse.

- columns:

  Optional unique column names to project before collection.

- limit:

  Optional non-negative maximum number of rows to return.

- version:

  Optional non-negative Delta table version for time travel.

- result:

  Return a `"tibble"` or a disk-backed, single-use `"arrow_stream"`.
  Release a stream with `stream[["release"]]()` when using 'nanoarrow'
  directly, or close the 'arrow' reader that takes ownership of it

- verbose:

  Whether to report authentication and read progress.

- tenant_id:

  Entra tenant ID. Defaults to `FABRICQUERYR_TENANT_ID`.

- client_id:

  Entra application ID. Defaults to `FABRICQUERYR_CLIENT_ID`, then the
  Azure CLI application ID.

- token:

  Optional access token or audience-aware token-provider function.

- auth_args:

  Additional sign-in options passed to
  [`AzureAuth::get_azure_token()`](https://rdrr.io/pkg/AzureAuth/man/get_azure_token.html).

- dfs_base:

  OneLake DFS service address. A private or regional endpoint on a
  discovered object is preferred when this argument is omitted.

- api_base:

  Optional Fabric API address for the default schema lookup.

## Value

A tibble, or a disk-backed `nanoarrow_array_stream` when
`result = "arrow_stream"`. Explicit release deletes its temporary file.

## Details

Direct reads use the Python runtime described in
[`fabric_delta_config()`](https://kennispunttwente.github.io/fabricQueryR/reference/fabric_delta_config.md).
See
[`fabric_onelake_read_delta_table()`](https://kennispunttwente.github.io/fabricQueryR/reference/fabric_onelake_read_delta_table.md)
for runtime setup, supported Delta features, OneLake permissions, and
column-type conversion rules.

## References

[OneLake table APIs for
Delta](https://learn.microsoft.com/en-us/fabric/onelake/table-apis/delta-table-apis-overview)

[Connect to
OneLake](https://learn.microsoft.com/en-us/fabric/onelake/onelake-access-api)

## Examples

``` r
if (FALSE) { # \dontrun{
# Discover both the Lakehouse and the table to read
workspace <- fabric_workspaces()[[1L]]
lakehouse <- fabric_lakehouses(workspace)[[1L]]
tables <- fabric_lakehouse_tables(lakehouse)
table <- tables[1L, ]

# Read the discovered table into a tibble
rows <- fabric_lakehouse_read_table(lakehouse, table)

# Count rows in batches when the full table may not fit in R memory
row_count <- local({
  stream <- fabric_lakehouse_read_table(
    lakehouse,
    table,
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
