#' Discover OneLake schemas and individual tables
#'
#' These helpers expose the read-only OneLake Delta table metadata API for
#' Lakehouses and Warehouses. The schema helpers follow every metadata page.
#' The singular table helpers retrieve one table's full column metadata without
#' listing every table in every schema.
#'
#' @param lakehouse Lakehouse GUID, exact display name, or one Lakehouse object
#'   returned by [fabric_lakehouses()].
#' @param warehouse Warehouse GUID, exact display name, or one Warehouse object
#'   returned by [fabric_warehouses()].
#' @param workspace Workspace GUID, exact display name, or discovered workspace.
#'   Omit it when the item object contains `workspaceId`.
#' @param table Table name, or a record containing a `name`, `table`, or
#'   `displayName` field. A record can also supply `schema`.
#' @param schema Schema containing `table`. Defaults to the Lakehouse default
#'   schema when available, otherwise `"dbo"`.
#' @param page_size Optional maximum schemas requested per metadata page, from
#'   1 to 100. All continuation tokens are followed.
#' @param tenant_id Entra tenant ID. Defaults to
#'   `FABRICQUERYR_TENANT_ID`.
#' @param client_id Entra application ID. Defaults to
#'   `FABRICQUERYR_CLIENT_ID`, then the Azure CLI application ID.
#' @param token Optional access token or audience-aware token-provider function.
#' @param storage_token Optional separate Azure Storage token or token-provider
#'   function. Supply it when `token` is fixed and Fabric item lookup is needed.
#' @param auth_args Additional sign-in options passed to `fabric_credential()`.
#' @param api_base Fabric REST API base used when an item name or GUID must be
#'   resolved. Most users should keep the default.
#' @param table_api_base OneLake Delta table API base URL. Most users should
#'   keep the default.
#' @param enrich_fabric For `fabric_lakehouse_table()`, also list the Fabric
#'   table inventory to enrich the result. Defaults to `FALSE`, so a complete
#'   discovered item needs only a Storage token. Setting `TRUE` requires both
#'   Fabric and Storage audiences; use an audience-aware provider or supply
#'   `token` and `storage_token` separately.
#'
#' @return The schema functions return a tibble with `name`, `catalog`,
#'   `full_name`, `comment`, `owner`, `schema_id`, timestamps, and the unmodified
#'   metadata record in `raw`. The table functions return one row with the same
#'   columns as [fabric_lakehouse_tables()] or [fabric_warehouse_tables()].
#'
#' @section Permissions:
#' The OneLake table API uses the Azure Storage token audience and requires
#' permission to read the item's tables through OneLake.
#'
#' @references
#' [Explore tables with OneLake catalog APIs](https://learn.microsoft.com/en-us/rest/api/fabric/articles/onelakecatalog/overview#explore-tables-within-an-item)
#'
#' [OneLake table APIs for Delta](https://learn.microsoft.com/en-us/fabric/onelake/table-apis/delta-table-apis-overview)
#' @name fabric_onelake_catalog
NULL

#' @rdname fabric_onelake_catalog
#' @export
#'
#' @examples
#' \dontrun{
#' workspace <- fabric_workspaces()[[1L]]
#' lakehouse <- fabric_lakehouses(workspace)[[1L]]
#'
#' schemas <- fabric_lakehouse_schemas(lakehouse)
#' orders <- fabric_lakehouse_table(lakehouse, "orders", schema = "dbo")
#' }
fabric_lakehouse_schemas <- function(
  lakehouse,
  workspace = NULL,
  page_size = NULL,
  tenant_id = Sys.getenv("FABRICQUERYR_TENANT_ID"),
  client_id = Sys.getenv(
    "FABRICQUERYR_CLIENT_ID",
    unset = "04b07795-8ddb-461a-bbee-02f9e1bf7b46"
  ),
  token = NULL,
  auth_args = list(),
  api_base = .fabric_api_base,
  table_api_base = .fabric_onelake_table_base,
  storage_token = NULL
) {
  .fabric_onelake_table_page_size(page_size)
  context <- .fabric_onelake_catalog_context(
    item = lakehouse,
    workspace = workspace,
    item_type = "Lakehouse",
    tenant_id = tenant_id,
    client_id = client_id,
    token = token,
    auth_args = auth_args,
    api_base = api_base,
    api_base_supplied = !missing(api_base),
    table_api_base = table_api_base,
    argument = "lakehouse",
    storage_token = storage_token
  )
  .fabric_onelake_schema_inventory(context, page_size)
}

#' @rdname fabric_onelake_catalog
#' @export
fabric_warehouse_schemas <- function(
  warehouse,
  workspace = NULL,
  page_size = NULL,
  tenant_id = Sys.getenv("FABRICQUERYR_TENANT_ID"),
  client_id = Sys.getenv(
    "FABRICQUERYR_CLIENT_ID",
    unset = "04b07795-8ddb-461a-bbee-02f9e1bf7b46"
  ),
  token = NULL,
  auth_args = list(),
  api_base = .fabric_api_base,
  table_api_base = .fabric_onelake_table_base,
  storage_token = NULL
) {
  .fabric_onelake_table_page_size(page_size)
  context <- .fabric_onelake_catalog_context(
    item = warehouse,
    workspace = workspace,
    item_type = "Warehouse",
    tenant_id = tenant_id,
    client_id = client_id,
    token = token,
    auth_args = auth_args,
    api_base = api_base,
    api_base_supplied = !missing(api_base),
    table_api_base = table_api_base,
    argument = "warehouse",
    storage_token = storage_token
  )
  .fabric_onelake_schema_inventory(context, page_size)
}

#' @rdname fabric_onelake_catalog
#' @export
fabric_lakehouse_table <- function(
  lakehouse,
  table,
  workspace = NULL,
  schema = NULL,
  tenant_id = Sys.getenv("FABRICQUERYR_TENANT_ID"),
  client_id = Sys.getenv(
    "FABRICQUERYR_CLIENT_ID",
    unset = "04b07795-8ddb-461a-bbee-02f9e1bf7b46"
  ),
  token = NULL,
  auth_args = list(),
  api_base = .fabric_api_base,
  table_api_base = .fabric_onelake_table_base,
  storage_token = NULL,
  enrich_fabric = FALSE
) {
  if (
    !is.logical(enrich_fabric) ||
      length(enrich_fabric) != 1L ||
      is.na(enrich_fabric)
  ) {
    .fabric_abort("enrich_fabric must be TRUE or FALSE")
  }
  context <- .fabric_onelake_catalog_context(
    item = lakehouse,
    workspace = workspace,
    item_type = "Lakehouse",
    tenant_id = tenant_id,
    client_id = client_id,
    token = token,
    auth_args = auth_args,
    api_base = api_base,
    api_base_supplied = !missing(api_base),
    table_api_base = table_api_base,
    argument = "lakehouse",
    storage_token = storage_token
  )
  table_target <- .fabric_onelake_table_target(
    table, schema, default_schema = context[["default_schema"]], context = context
  )
  fabric_records <- if (enrich_fabric) {
    .fabric_lakehouse_fabric_inventory(
      context[["item_target"]],
      context[["credential"]],
      page_size = NULL
    )
  } else {
    list()
  }
  .fabric_onelake_table_detail(context, table_target, fabric_records)
}

#' @rdname fabric_onelake_catalog
#' @export
fabric_warehouse_table <- function(
  warehouse,
  table,
  workspace = NULL,
  schema = NULL,
  tenant_id = Sys.getenv("FABRICQUERYR_TENANT_ID"),
  client_id = Sys.getenv(
    "FABRICQUERYR_CLIENT_ID",
    unset = "04b07795-8ddb-461a-bbee-02f9e1bf7b46"
  ),
  token = NULL,
  auth_args = list(),
  api_base = .fabric_api_base,
  table_api_base = .fabric_onelake_table_base,
  storage_token = NULL
) {
  context <- .fabric_onelake_catalog_context(
    item = warehouse,
    workspace = workspace,
    item_type = "Warehouse",
    tenant_id = tenant_id,
    client_id = client_id,
    token = token,
    auth_args = auth_args,
    api_base = api_base,
    api_base_supplied = !missing(api_base),
    table_api_base = table_api_base,
    argument = "warehouse",
    storage_token = storage_token
  )
  table_target <- .fabric_onelake_table_target(
    table, schema, default_schema = "dbo", context = context
  )
  .fabric_onelake_table_detail(context, table_target)
}

.fabric_onelake_catalog_context <- function(
  item,
  workspace,
  item_type,
  tenant_id,
  client_id,
  token,
  auth_args,
  api_base,
  api_base_supplied,
  table_api_base,
  argument,
  storage_token
) {
  domain <- switch(
    item_type,
    Lakehouse = "lakehouse",
    Warehouse = "warehouse",
    MirroredDatabase = "mirrored_database"
  )
  error_class <- c(
    paste0("fabric_", domain, "_protocol_error"),
    paste0("fabric_", domain, "_error")
  )
  base <- fabric_api_base(api_base)
  table_base <- if (is.null(table_api_base)) {
    NULL
  } else {
    .fabric_onelake_table_api_base(
      table_api_base,
      error_class = error_class
    )
  }
  credential <- fabric_credential(
    tenant_id = tenant_id,
    client_id = client_id,
    token = token,
    auth_args = auth_args
  )
  storage_credential <- if (is.null(storage_token)) {
    credential
  } else {
    fabric_credential(token = storage_token)
  }
  item_target <- if (identical(item_type, "Lakehouse")) {
    .fabric_lakehouse_target(
      item,
      workspace,
      credential,
      base,
      use_workspace_endpoint = !api_base_supplied
    )
  } else {
    .fabric_warehouse_resolve_item(
      item,
      workspace,
      expected_type = item_type,
      credential = credential,
      api_base = base,
      api_base_supplied = api_base_supplied,
      require_sql = FALSE,
      argument = argument
    )
  }
  list(
    workspace_id = item_target[["workspace_id"]],
    item_id = item_target[["lakehouse_id"]] %||% item_target[["item_id"]],
    catalog_aliases = .fabric_onelake_catalog_aliases(item_target[["record"]] %||% item, item_type),
    default_schema = item_target[["default_schema"]] %||% fabric_default_schema(item_target[["record"]]),
    table_base = table_base,
    credential = credential,
    storage_credential = storage_credential,
    item_target = item_target,
    error_class = error_class
  )
}

.fabric_onelake_catalog_aliases <- function(item, type) {
  record <- fabric_as_record(item)
  name <- fabric_record_value(record, "displayName")
  if (is.character(item) && length(item) == 1L && !fabric_is_guid(item)) {
    name <- item
  }
  if (is.null(name)) return(character())
  type <- type %||% fabric_record_value(record, "type")
  c(name, if (!is.null(type)) paste(name, type, sep = "."))
}

# Verify the logical identity before attaching the requested item's IDs.
# Storage locations can legitimately point elsewhere for shortcuts.
.fabric_onelake_validate_identity <- function(
  record, catalog, schema, error_class, table = NULL, require_name = FALSE
) {
  if (!is.list(record) || (require_name && is.null(record[["name"]]))) {
    .fabric_abort("OneLake returned invalid table metadata", class = error_class)
  }
  expected <- list(catalog_name = catalog, schema_name = schema, name = table)
  for (field in names(expected)) {
    choices <- expected[[field]]
    if (is.null(choices) || !field %in% names(record)) next
    value <- record[[field]]
    valid <- sum(names(record) == field) == 1L && is.character(value) &&
      length(value) == 1L && !is.na(value) && nzchar(value)
    if (valid && field == "catalog_name") {
      if (fabric_is_guid(value)) choices <- choices[1L]
      value <- tolower(value)
      choices <- tolower(choices)
    }
    if (!valid || !value %in% choices) {
      .fabric_abort(
        paste0("OneLake returned a conflicting ", field, " for the requested metadata"),
        class = error_class
      )
    }
  }
  invisible(NULL)
}

.fabric_onelake_catalog_url <- function(context) {
  paste0(
    context[["table_base"]],
    "/",
    onelake_encode_path(context[["workspace_id"]], context[["item_id"]]),
    "/api/2.1/unity-catalog"
  )
}

.fabric_onelake_schema_inventory <- function(context, page_size) {
  records <- .fabric_onelake_table_pages(
    paste0(.fabric_onelake_catalog_url(context), "/schemas"),
    field = "schemas",
    query = list(catalog_name = context[["item_id"]]),
    catalog_aliases = context[["catalog_aliases"]],
    credential = context[["storage_credential"]],
    page_size = page_size,
    error_class = context[["error_class"]]
  )
  rows <- lapply(
    records,
    .fabric_onelake_schema_row,
    item_id = context[["item_id"]],
    error_class = context[["error_class"]]
  )
  .fabric_onelake_schema_tibble(rows)
}

.fabric_onelake_schema_row <- function(record, item_id, error_class) {
  name <- record[["name"]]
  if (
    !is.character(name) ||
      length(name) != 1L ||
      is.na(name) ||
      !nzchar(name)
  ) {
    .fabric_abort(
      "OneLake returned schema metadata without one non-empty name",
      class = error_class
    )
  }
  catalog <- as.character(record[["catalog_name"]] %||% item_id)
  list(
    name = name,
    catalog = catalog,
    full_name = as.character(
      record[["full_name"]] %||% paste(catalog, name, sep = ".")
    ),
    comment = as.character(record[["comment"]] %||% NA_character_),
    owner = as.character(record[["owner"]] %||% NA_character_),
    schema_id = as.character(record[["schema_id"]] %||% NA_character_),
    created_at = .fabric_onelake_epoch_ms(record[["created_at"]]),
    updated_at = .fabric_onelake_epoch_ms(record[["updated_at"]]),
    raw = record
  )
}

.fabric_onelake_schema_tibble <- function(rows) {
  empty <- tibble::tibble(
    name = character(),
    catalog = character(),
    full_name = character(),
    comment = character(),
    owner = character(),
    schema_id = character(),
    created_at = as.POSIXct(character(), tz = "UTC"),
    updated_at = as.POSIXct(character(), tz = "UTC"),
    raw = list()
  )
  if (!length(rows)) {
    return(empty)
  }
  tibble::tibble(
    name = vapply(rows, `[[`, character(1), "name"),
    catalog = vapply(rows, `[[`, character(1), "catalog"),
    full_name = vapply(rows, `[[`, character(1), "full_name"),
    comment = vapply(rows, `[[`, character(1), "comment"),
    owner = vapply(rows, `[[`, character(1), "owner"),
    schema_id = vapply(rows, `[[`, character(1), "schema_id"),
    created_at = as.POSIXct(
      vapply(rows, function(row) as.numeric(row[["created_at"]]), numeric(1)),
      origin = "1970-01-01",
      tz = "UTC"
    ),
    updated_at = as.POSIXct(
      vapply(rows, function(row) as.numeric(row[["updated_at"]]), numeric(1)),
      origin = "1970-01-01",
      tz = "UTC"
    ),
    raw = lapply(rows, `[[`, "raw")
  )
}

.fabric_onelake_table_target <- function(
  table, schema, default_schema, context = NULL, use_storage = FALSE
) {
  reference <- fabric_table_reference(table, schema)
  if (!is.null(context)) {
    storage <- .fabric_onelake_table_storage(.fabric_onelake_table_owner(reference), context)
    if (use_storage && is.null(schema) && !is.null(storage)) {
      return(list(table = storage[["table"]], schema = storage[["schema"]] %||% ""))
    }
  }
  .fabric_onelake_table_identifiers(reference, default_schema)
}

.fabric_onelake_table_identifiers <- function(reference, default_schema) {
  table <- reference[["name"]]
  schema <- reference[["schema"]] %||% default_schema %||% "dbo"
  .fabric_lakehouse_nonempty(table, "table")
  .fabric_lakehouse_nonempty(schema, "schema")
  list(table = table, schema = schema)
}

# Catalog ownership takes precedence over a shortcut's physical location.
.fabric_onelake_table_owner <- function(reference) {
  record <- reference[["record"]]
  if (is.null(record)) return(NULL)
  storage <- .fabric_onelake_table_storage_target(record)
  metadata <- fabric_table_metadata(record, "schema_metadata")
  raw <- fabric_table_metadata(record, "raw")
  source <- reference[["owner"]]
  if (is.list(metadata)) {
    for (field in c("item_id", "workspace_id")) {
      if (!is.null(source[[field]]) && !is.null(metadata[[field]]) &&
          !identical(tolower(metadata[[field]]), tolower(source[[field]]))) {
        fabric_table_conflict("Conflicting owners in the table metadata.")
      }
    }
  }
  catalog <- source[["item_id"]] %||%
    if (is.list(metadata)) fabric_record_value(metadata, "item_id", "catalog_name")
  owner <- source[["workspace_id"]] %||%
    if (is.list(metadata)) fabric_record_value(metadata, "workspace_id")
  if (is.null(catalog) && is.list(raw)) {
    catalog <- fabric_record_value(raw, "catalog_name")
  }
  catalog <- catalog %||% fabric_record_value(record, "catalog_name")
  type <- fabric_record_value(record, "type", "table_type")
  if (is.null(catalog) && identical(tolower(type), "external") && !is.null(storage)) {
    fabric_table_conflict("An external table's storage path cannot establish its catalog owner.")
  }
  list(
    item = catalog %||% storage[["item"]],
    workspace = owner %||% if (is.null(catalog)) storage[["workspace"]],
    sql = source[["sql"]],
    name = reference[["name"]],
    schema = reference[["schema"]],
    storage = storage
  )
}

.fabric_onelake_table_storage <- function(
  origin, target, lakehouse_read = FALSE
) {
  if (is.null(origin)) return(NULL)
  if (!is.null(origin[["sql"]])) {
    if (!is.null(target[["sql"]])) {
      if (!identical(origin[["sql"]], target[["sql"]])) {
        fabric_table_conflict("The table belongs to a different SQL endpoint or database.")
      }
      # Server strings have no Fabric IDs. The full SQL coordinates must match.
      if (is.null(target[["item_id"]]) || is.null(origin[["item"]])) return(NULL)
    } else if (is.null(origin[["item"]])) {
      fabric_table_conflict("Cannot verify a SQL catalog against this OneLake item.")
    }
  }
  record <- target[["record"]] %||% target[["item_target"]][["record"]] %||%
    target[["item_target"]][["lakehouse_record"]]
  item_type <- if (lakehouse_read) "Lakehouse" else fabric_record_value(record, "type")
  item_name <- function(value) {
    if (is.null(value)) return(NULL)
    if (is.null(item_type) || !tolower(item_type) %in% c("lakehouse", "warehouse", "mirroreddatabase")) {
      return(value)
    }
    sub(paste0("\\.", item_type, "$"), "", value, ignore.case = TRUE)
  }
  item <- c(target[["item_id"]], fabric_record_value(record, "displayName"))
  workspace <- c(target[["workspace_id"]], fabric_record_value(record, "workspaceDisplayName"))
  matches <- function(value, choices) {
    if (is.null(value)) return(TRUE)
    if (!is.character(value) || length(value) != 1L || is.na(value)) return(FALSE)
    if (fabric_is_guid(value)) choices <- choices[1L]
    tolower(value) %in% tolower(choices)
  }
  if (
    !matches(item_name(origin[["item"]]), item_name(item)) ||
      !matches(origin[["workspace"]], workspace)
  ) {
    .fabric_abort(
      if (lakehouse_read) {
        paste(
          "The table belongs to a different Lakehouse or workspace or its owner cannot be verified.",
          "Supply the discovered Lakehouse or both GUIDs."
        )
      } else {
        "The table belongs to a different OneLake item or workspace, or its owner cannot be verified"
      },
      class = c(
        "fabric_onelake_table_target_conflict", "fabric_table_target_conflict",
        if (lakehouse_read) c("fabric_lakehouse_read_error", "fabric_delta_error")
      )
    )
  }
  storage <- origin[["storage"]]
  if (is.null(storage) || !matches(item_name(storage[["item"]]), item_name(item)) ||
      !matches(storage[["workspace"]], workspace)) {
    return(NULL)
  }
  # A local shortcut can point at another table in the same item. Use
  # storage to infer a flat layout only when it describes the selected name.
  if (!identical(storage[["table"]], origin[["name"]]) ||
      (!is.null(storage[["schema"]]) && !is.null(origin[["schema"]]) &&
       !identical(storage[["schema"]], origin[["schema"]]))) {
    return(NULL)
  }
  storage
}

# Recover a table's physical OneLake layout from the authoritative catalog
# location. Schema-disabled items report a compatibility schema of dbo even
# though their Delta directory is directly below Tables/.
.fabric_onelake_table_storage_target <- function(table) {
  record <- if (is.data.frame(table)) {
    fabric_as_record(table)
  } else if (is.list(table)) {
    table
  } else {
    NULL
  }
  if (is.null(record)) {
    return(NULL)
  }
  location <- fabric_record_value(record, "storage_location", "location")
  if (
    is.null(location) ||
      !is.character(location) ||
      length(location) != 1L ||
      is.na(location) ||
      !nzchar(location)
  ) {
    return(NULL)
  }
  target <- try(onelake_parse_uri(location), silent = TRUE)
  if (inherits(target, "try-error")) {
    return(NULL)
  }
  pieces <- strsplit(target[["path"]], "/", fixed = TRUE)[[1L]]
  if (
    !length(pieces) %in% c(2L, 3L) ||
      !identical(tolower(pieces[[1L]]), "tables")
  ) {
    return(NULL)
  }
  list(
    workspace = target[["workspace"]],
    item = target[["item"]],
    table = pieces[[length(pieces)]],
    schema = if (length(pieces) == 3L) pieces[[2L]] else NULL
  )
}

.fabric_onelake_table_detail <- function(
  context,
  table_target,
  fabric_records = list()
) {
  full_name <- paste(
    context[["item_id"]],
    table_target[["schema"]],
    table_target[["table"]],
    sep = "."
  )
  request <- httr2::req_url_query(
    httr2::request(paste0(
      .fabric_onelake_catalog_url(context),
      "/tables/",
      utils::URLencode(full_name, reserved = TRUE, repeated = TRUE)
    )),
    catalog_name = context[["item_id"]],
    schema_name = table_target[["schema"]]
  )
  record <- .httr2_json(
    request,
    simplifyVector = FALSE,
    credential = context[["storage_credential"]],
    audience = .fabric_audience[["storage"]]
  )
  .fabric_onelake_validate_identity(
    record, c(context[["item_id"]], context[["catalog_aliases"]]), table_target[["schema"]],
    context[["error_class"]], table_target[["table"]], require_name = TRUE
  )
  schema_record <- list(name = table_target[["schema"]])
  schema_record[["lakehouse_schema_enabled"]] <- .fabric_lakehouse_schema_enabled(
    context[["item_target"]][["lakehouse_record"]]
  )
  row <- .fabric_onelake_table_row(
    record,
    workspace_id = context[["workspace_id"]],
    item_id = context[["item_id"]],
    schema_name = table_target[["schema"]],
    schema_record = schema_record,
    fabric_record = .fabric_lakehouse_match_fabric_table(
      record,
      table_target[["schema"]],
      fabric_records
    )
  )
  .fabric_onelake_table_tibble(list(row))
}
