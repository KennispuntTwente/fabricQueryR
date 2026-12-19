#' Discover and read tables through a Fabric SQL endpoint
#'
#' These helpers provide a target-independent metadata and table-read layer for
#' Fabric SQL endpoints. They accept Lakehouse, Warehouse, Warehouse snapshot,
#' and SQL Database objects, or the same direct server inputs as
#' [fabric_sql_query()]. Discovery uses SQL catalog metadata views and is
#' limited by the caller's SQL metadata permissions. Each discovery call uses
#' one query, including column metadata when `detail = TRUE`, on one connection
#' per attempt. The connection closes before the result is returned.
#'
#' @param server Fabric SQL endpoint, portal connection string, or discovered
#'   SQL-capable item object.
#' @param schema Optional schema filter. `fabric_sql_read_table()` defaults to
#'   the schema in a discovered table row, otherwise `"dbo"`.
#' @param detail Whether table or view discovery should retrieve column
#'   metadata.
#' @param table Table or view name, or a one-row data frame or named list
#'   containing `name` and optionally `schema`. Keep the full listing row to
#'   check its owner. A SQL row must match the server, port, and database
#'   used to list it, including any explicit database override. A OneLake
#'   row requires a matching discovered item. To look up the same name in
#'   another database or schema, pass `row$name` and the desired `schema`.
#' @param columns Optional unique column names to project.
#' @param limit Optional non-negative maximum number of rows to return.
#' @param result Result representation for `fabric_sql_read_table()`; either a
#'   tibble or a single-use Arrow stream.
#' @param database Optional catalog/database. An explicit value overrides one
#'   discovered from `server`.
#' @param target_type Kind of Fabric SQL target. Keep `"auto"` unless a custom
#'   hostname prevents automatic identification.
#' @param backend SQL driver backend, either `"odbc"` or `"adbc"`.
#' @param token Optional SQL access token or audience-aware token-provider
#'   function.
#' @param ... Additional authentication, driver, endpoint, timeout, verbosity,
#'   and retry options passed to [fabric_sql_query()]. Query text, parameters,
#'   read-only status, and idempotency are controlled by these helpers and
#'   cannot be supplied here.
#'
#' @return `fabric_sql_tables()` and `fabric_sql_views()` return a tibble with
#'   object `name`, `schema`, `full_name`, `type`, optional view `definition`,
#'   list-column `columns`, and the discovery fields in `raw`. Each raw
#'   record carries its source as an attribute.
#'   `fabric_sql_read_table()` returns a tibble or `nanoarrow_array_stream`.
#'
#' @references
#' [System information schema views](https://learn.microsoft.com/en-us/sql/relational-databases/system-information-schema-views/system-information-schema-views-transact-sql)
#'
#' [SQL module definitions](https://learn.microsoft.com/en-us/sql/relational-databases/system-catalog-views/sys-sql-modules-transact-sql)
#'
#' [Fabric SQL analytics endpoints](https://learn.microsoft.com/en-us/fabric/data-engineering/lakehouse-sql-analytics-endpoint)
#' @name fabric_sql_tables
NULL

#' @rdname fabric_sql_tables
#' @export
#'
#' @examples
#' \dontrun{
#' workspace <- fabric_workspaces()[[1L]]
#' warehouse <- fabric_warehouses(workspace)[[1L]]
#'
#' tables <- fabric_sql_tables(warehouse, schema = "dbo")
#' rows <- fabric_sql_read_table(warehouse, tables[1L, ], limit = 1000)
#' views <- fabric_sql_views(warehouse)
#' }
fabric_sql_tables <- function(
  server,
  schema = NULL,
  detail = TRUE,
  database = NULL,
  target_type = c(
    "auto",
    "lakehouse",
    "warehouse",
    "sql_database",
    "sql_analytics_endpoint"
  ),
  backend = c("odbc", "adbc"),
  token = NULL,
  ...
) {
  .fabric_sql_object_inventory(
    object_type = "BASE TABLE",
    server = server,
    schema = schema,
    detail = detail,
    database = database,
    target_type = match.arg(target_type),
    backend = match.arg(backend),
    token = token,
    dots = list(...)
  )
}

#' @rdname fabric_sql_tables
#' @export
fabric_sql_views <- function(
  server,
  schema = NULL,
  detail = TRUE,
  database = NULL,
  target_type = c(
    "auto",
    "lakehouse",
    "warehouse",
    "sql_database",
    "sql_analytics_endpoint"
  ),
  backend = c("odbc", "adbc"),
  token = NULL,
  ...
) {
  .fabric_sql_object_inventory(
    object_type = "VIEW",
    server = server,
    schema = schema,
    detail = detail,
    database = database,
    target_type = match.arg(target_type),
    backend = match.arg(backend),
    token = token,
    dots = list(...)
  )
}

#' @rdname fabric_sql_tables
#' @export
fabric_sql_read_table <- function(
  server,
  table,
  schema = NULL,
  columns = NULL,
  limit = NULL,
  result = c("tibble", "arrow_stream"),
  database = NULL,
  target_type = c(
    "auto",
    "lakehouse",
    "warehouse",
    "sql_database",
    "sql_analytics_endpoint"
  ),
  backend = c("odbc", "adbc"),
  token = NULL,
  ...
) {
  reference <- fabric_table_reference(table, schema, service = "sql")
  table_target <- list(table = reference[["name"]], schema = reference[["schema"]] %||% "dbo")
  .fabric_sql_name(table_target[["table"]], "table")
  .fabric_sql_name(table_target[["schema"]], "schema")
  if (!is.null(reference[["record"]])) {
    destination <- .fabric_sql_item_target(
      server, database, match.arg(target_type), list(...)[["port"]]
    )
    .fabric_onelake_table_storage(.fabric_onelake_table_owner(reference), destination)
  }
  columns <- .fabric_sql_projection(columns)
  .fabric_sql_limit(limit)
  selection <- if (is.null(columns)) {
    "*"
  } else {
    paste(
      vapply(columns, .fabric_sql_quote_identifier, character(1)),
      collapse = ", "
    )
  }
  top <- if (is.null(limit)) {
    ""
  } else {
    paste0(" TOP (", format(limit, scientific = FALSE, trim = TRUE), ")")
  }
  sql <- paste0(
    "SELECT",
    top,
    " ",
    selection,
    " FROM ",
    .fabric_sql_quote_identifier(table_target[["schema"]]),
    ".",
    .fabric_sql_quote_identifier(table_target[["table"]])
  )
  .fabric_sql_helper_query(
    server = server,
    sql = sql,
    params = NULL,
    result = match.arg(result),
    database = database,
    target_type = match.arg(target_type),
    backend = match.arg(backend),
    token = token,
    dots = list(...)
  )
}

.fabric_sql_object_inventory <- function(
  object_type,
  server,
  schema,
  detail,
  database,
  target_type,
  backend,
  token,
  dots
) {
  if (!is.null(schema)) {
    .fabric_sql_name(schema, "schema")
  }
  .fabric_operation_logical(detail, "detail")
  params <- if (is.null(schema)) NULL else list(schema)
  objects <- .fabric_sql_helper_query(
    server = server,
    sql = .fabric_sql_objects_sql(object_type, schema, detail),
    params = params,
    result = "tibble",
    database = database,
    target_type = target_type,
    backend = backend,
    token = token,
    dots = dots
  )
  objects <- .fabric_sql_metadata_columns(
    objects,
    c("schema_name", "object_name", "object_type")
  )
  if (!nrow(objects)) {
    return(.fabric_sql_object_tibble())
  }

  column_rows <- NULL
  if (isTRUE(detail)) {
    column_fields <- c(
      "column_name",
      "ordinal_position",
      "column_default",
      "is_nullable",
      "data_type",
      "character_maximum_length",
      "numeric_precision",
      "numeric_scale",
      "datetime_precision",
      "collation_name"
    )
    objects <- .fabric_sql_metadata_columns(objects, column_fields)
    # Keep the object and column raw records separate, as with detail = FALSE.
    # The left join retains objects even when no column metadata is visible.
    column_rows <- objects[
      !is.na(objects[["column_name"]]),
      c("schema_name", "object_name", column_fields),
      drop = FALSE
    ]
    objects <- unique(
      objects[, setdiff(names(objects), column_fields), drop = FALSE]
    )
  }

  target <- .fabric_sql_item_target(server, database, target_type, dots[["port"]])
  owner <- target[c("item_id", "workspace_id", "sql")]
  rows <- lapply(seq_len(nrow(objects)), function(index) {
    object <- objects[index, , drop = FALSE]
    object_columns <- list()
    if (!is.null(column_rows) && nrow(column_rows)) {
      matches <- which(
        column_rows[["schema_name"]] == object[["schema_name"]][[1L]] &
          column_rows[["object_name"]] == object[["object_name"]][[1L]]
      )
      object_columns <- lapply(matches, function(column_index) {
        .fabric_sql_column_record(
          column_rows[column_index, , drop = FALSE]
        )
      })
    }
    definition <- if ("view_definition" %in% names(object)) {
      .fabric_sql_optional_character(object[["view_definition"]][[1L]])
    } else {
      NA_character_
    }
    name <- as.character(object[["object_name"]][[1L]])
    schema_name <- as.character(object[["schema_name"]][[1L]])
    source <- fabric_table_source("sql", name, schema_name, owner)
    list(
      name = name,
      schema = schema_name,
      full_name = paste(
        object[["schema_name"]][[1L]],
        object[["object_name"]][[1L]],
        sep = "."
      ),
      type = as.character(object[["object_type"]][[1L]]),
      definition = definition,
      columns = structure(object_columns, fabric_table_source = source),
      raw = structure(as.list(object), fabric_table_source = source)
    )
  })
  .fabric_sql_object_tibble(rows)
}

.fabric_sql_objects_sql <- function(object_type, schema, detail) {
  definition <- if (identical(object_type, "VIEW")) {
    paste0(
      ", m.definition AS view_definition, ",
      "v.CHECK_OPTION AS check_option, ",
      "v.IS_UPDATABLE AS is_updatable"
    )
  } else {
    ""
  }
  from <- if (identical(object_type, "VIEW")) {
    paste0(
      " FROM INFORMATION_SCHEMA.TABLES AS t ",
      "LEFT JOIN INFORMATION_SCHEMA.VIEWS AS v ",
      "ON v.TABLE_CATALOG = t.TABLE_CATALOG ",
      "AND v.TABLE_SCHEMA = t.TABLE_SCHEMA ",
      "AND v.TABLE_NAME = t.TABLE_NAME ",
      "LEFT JOIN sys.schemas AS s ",
      "ON s.name = t.TABLE_SCHEMA ",
      "LEFT JOIN sys.views AS sv ",
      "ON sv.schema_id = s.schema_id ",
      "AND sv.name = t.TABLE_NAME ",
      "LEFT JOIN sys.sql_modules AS m ",
      "ON m.object_id = sv.object_id"
    )
  } else {
    " FROM INFORMATION_SCHEMA.TABLES AS t"
  }
  # These bounded catalog integers fit exactly in float(53), including every
  # SQL INT value, and avoid ODBC's reserved R integer NA representation.
  columns <- if (isTRUE(detail)) {
    paste0(
      ", c.COLUMN_NAME AS column_name, ",
      "CAST(c.ORDINAL_POSITION AS float) AS ordinal_position, ",
      "c.COLUMN_DEFAULT AS column_default, ",
      "c.IS_NULLABLE AS is_nullable, ",
      "c.DATA_TYPE AS data_type, ",
      "CAST(c.CHARACTER_MAXIMUM_LENGTH AS float) AS character_maximum_length, ",
      "CAST(c.NUMERIC_PRECISION AS float) AS numeric_precision, ",
      "CAST(c.NUMERIC_SCALE AS float) AS numeric_scale, ",
      "CAST(c.DATETIME_PRECISION AS float) AS datetime_precision, ",
      "c.COLLATION_NAME AS collation_name"
    )
  } else {
    ""
  }
  column_join <- if (isTRUE(detail)) {
    paste0(
      " LEFT JOIN INFORMATION_SCHEMA.COLUMNS AS c ",
      "ON c.TABLE_CATALOG = t.TABLE_CATALOG ",
      "AND c.TABLE_SCHEMA = t.TABLE_SCHEMA ",
      "AND c.TABLE_NAME = t.TABLE_NAME"
    )
  } else {
    ""
  }
  paste0(
    "SELECT t.TABLE_SCHEMA AS schema_name, ",
    "t.TABLE_NAME AS object_name, ",
    "t.TABLE_TYPE AS object_type",
    definition,
    columns,
    from,
    column_join,
    " WHERE t.TABLE_TYPE = '",
    object_type,
    "'",
    if (is.null(schema)) "" else " AND t.TABLE_SCHEMA = ?",
    " ORDER BY t.TABLE_SCHEMA, t.TABLE_NAME",
    if (isTRUE(detail)) ", c.ORDINAL_POSITION" else ""
  )
}

.fabric_sql_metadata_columns <- function(value, required) {
  indices <- match(tolower(required), tolower(names(value)))
  if (anyNA(indices)) {
    .fabric_abort(
      paste0(
        "Fabric SQL metadata result is missing: ",
        paste(required[is.na(indices)], collapse = ", ")
      ),
      class = "fabric_sql_metadata_error"
    )
  }
  names(value)[indices] <- required
  value
}

.fabric_sql_column_record <- function(row) {
  list(
    name = as.character(row[["column_name"]][[1L]]),
    ordinal_position = as.integer(row[["ordinal_position"]][[1L]]),
    default = .fabric_sql_optional_character(row[["column_default"]][[1L]]),
    nullable = identical(toupper(as.character(row[["is_nullable"]][[1L]])), "YES"),
    data_type = as.character(row[["data_type"]][[1L]]),
    character_maximum_length = .fabric_sql_optional_number(
      row[["character_maximum_length"]][[1L]]
    ),
    numeric_precision = .fabric_sql_optional_number(
      row[["numeric_precision"]][[1L]]
    ),
    numeric_scale = .fabric_sql_optional_number(row[["numeric_scale"]][[1L]]),
    datetime_precision = .fabric_sql_optional_number(
      row[["datetime_precision"]][[1L]]
    ),
    collation = .fabric_sql_optional_character(row[["collation_name"]][[1L]]),
    raw = as.list(row)
  )
}

.fabric_sql_object_tibble <- function(rows = list()) {
  if (!length(rows)) {
    return(tibble::tibble(
      name = character(),
      schema = character(),
      full_name = character(),
      type = character(),
      definition = character(),
      columns = list(),
      raw = list()
    ))
  }
  tibble::tibble(
    name = vapply(rows, `[[`, character(1), "name"),
    schema = vapply(rows, `[[`, character(1), "schema"),
    full_name = vapply(rows, `[[`, character(1), "full_name"),
    type = vapply(rows, `[[`, character(1), "type"),
    definition = vapply(rows, `[[`, character(1), "definition"),
    columns = lapply(rows, `[[`, "columns"),
    raw = lapply(rows, `[[`, "raw")
  )
}

.fabric_sql_helper_query <- function(
  server,
  sql,
  params,
  result,
  database,
  target_type,
  backend,
  token,
  dots
) {
  reserved <- intersect(
    names(dots),
    c("server", "sql", "params", "result", "read_only", "idempotent")
  )
  if (length(reserved)) {
    .fabric_abort(
      paste0(
        "These arguments are controlled by the SQL table helper: ",
        paste(reserved, collapse = ", ")
      ),
      class = "fabric_sql_metadata_error"
    )
  }
  do.call(
    fabric_sql_query,
    c(
      list(
        server = server,
        sql = sql,
        params = params,
        result = result,
        database = database,
        target_type = target_type,
        backend = backend,
        token = token,
        read_only = TRUE,
        idempotent = TRUE
      ),
      dots
    )
  )
}

.fabric_sql_item_target <- function(server, database = NULL, target_type = "auto", port = NULL) {
  record <- fabric_as_record(server)
  info <- fabric_sql_connection_info(server, database, target_type, port)
  # An override can select a different catalog on the item's server.
  # Only keep Fabric IDs when they describe the actual SQL destination.
  if (!is.null(record) && (!is.null(database) || !is.null(port))) {
    default <- tryCatch(
      fabric_sql_connection_info(record, target_type = target_type),
      fabric_sql_target_conflict = function(error) NULL
    )
    fields <- c("server", "port", "database")
    if (is.null(default) || !identical(default[fields], info[fields])) {
      record <- NULL
    }
  }
  list(
    record = record,
    item_id = fabric_record_value(record, "id"),
    workspace_id = fabric_item_workspace_id(record),
    sql = list(server = tolower(info[["server"]]), port = info[["port"]], database = info[["database"]])
  )
}

.fabric_sql_projection <- function(columns) {
  if (is.null(columns)) {
    return(NULL)
  }
  if (!is.character(columns) || !length(columns) || anyNA(columns)) {
    .fabric_abort(
      "columns must be NULL or a non-empty character vector",
      class = "fabric_sql_table_error"
    )
  }
  for (column in columns) {
    .fabric_sql_name(column, "column")
  }
  if (anyDuplicated(columns)) {
    .fabric_abort(
      "columns must be unique",
      class = "fabric_sql_table_error"
    )
  }
  columns
}

.fabric_sql_limit <- function(limit) {
  if (is.null(limit)) {
    return(invisible(TRUE))
  }
  if (
    !is.numeric(limit) ||
      length(limit) != 1L ||
      is.na(limit) ||
      !is.finite(limit) ||
      limit < 0 ||
      limit != floor(limit)
  ) {
    .fabric_abort(
      "limit must be NULL or one non-negative whole number",
      class = "fabric_sql_table_error"
    )
  }
  invisible(TRUE)
}

.fabric_sql_name <- function(value, name) {
  if (
    !is.character(value) ||
      length(value) != 1L ||
      is.na(value) ||
      !nzchar(value) ||
      grepl("[\r\n]", value)
  ) {
    .fabric_abort(
      paste0(name, " must be one non-empty SQL identifier"),
      class = "fabric_sql_table_error"
    )
  }
  invisible(TRUE)
}

.fabric_sql_quote_identifier <- function(value) {
  paste0("[", gsub("]", "]]", value, fixed = TRUE), "]")
}

.fabric_sql_optional_character <- function(value) {
  if (length(value) != 1L || is.na(value)) {
    NA_character_
  } else {
    as.character(value)
  }
}

.fabric_sql_optional_number <- function(value) {
  number <- suppressWarnings(as.numeric(value))
  if (length(number) != 1L || is.na(number)) NA_real_ else number
}
