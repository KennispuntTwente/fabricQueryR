# Store the same reference on the raw record and the schema information.
# Either can be projected away. Combining inventories must preserve the
# reference per row without changing the public columns or raw field names.
fabric_table_source <- function(kind, name, schema = NULL, owner) {
  list(kind = kind, name = name, schema = schema, owner = owner)
}

fabric_table_binding <- function(record, service) {
  source <- attr(record, "fabric_table_source", exact = TRUE)
  for (field in c("raw", "schema_metadata", "columns")) {
    value <- record[[field]]
    candidate <- attr(value, "fabric_table_source", exact = TRUE)
    # as.list() leaves one outer list around list columns.
    if (is.null(candidate) && is.list(value) && length(value) == 1L) {
      candidate <- attr(value[[1L]], "fabric_table_source", exact = TRUE)
    }
    if (!is.null(source) && !is.null(candidate) && !identical(source, candidate)) {
      fabric_table_conflict("The metadata comes from different table selections.", service)
    }
    source <- source %||% candidate
  }
  source
}

fabric_table_conflict <- function(message, service = "onelake") {
  .fabric_abort(
    paste(message, "Pass the table name explicitly to select by name."),
    class = c(
      if (service == "kql") "fabric_kql_target_conflict" else "fabric_onelake_table_target_conflict",
      "fabric_table_target_conflict",
      if (service == "sql") "fabric_sql_table_error"
    )
  )
}

fabric_table_field <- function(record, fields, label, service) {
  values <- Filter(Negate(is.null), record[intersect(fields, names(record))])
  if (!length(values)) return(NULL)
  for (value in values) {
    if (!is.character(value) || length(value) != 1L || is.na(value) || !nzchar(value)) {
      fabric_table_conflict(paste("Invalid", label, "in table record."), service)
    }
  }
  if (length(unique(unlist(values, use.names = FALSE))) != 1L) {
    fabric_table_conflict(paste("Conflicting", label, "fields in table record."), service)
  }
  unname(values[[1L]])
}

# Normalize all supported row shapes before reducing a selection to a name.
# A bare name (or an unbound named list) can still use an explicit schema.
fabric_table_reference <- function(table, schema = NULL, service = "onelake") {
  # A label from schemas["prod"] is not part of the selected identifier.
  if (is.character(schema)) schema <- unname(schema)
  if (is.character(table)) return(list(name = unname(table), schema = schema))
  record <- if (is.data.frame(table)) fabric_as_record(table) else table
  keys <- names(record)
  if (!is.list(record) || is.null(keys) || anyNA(keys) || !all(nzchar(keys)) ||
      anyDuplicated(keys) || (!is.null(record[["id"]]) &&
        (!is.null(record[["type"]]) || !is.null(record[["displayName"]])))) {
    fabric_table_conflict("Expected a table name or a single table record.", service)
  }
  name <- fabric_table_field(record, c("name", "table", "displayName"), "table name", service)
  if (is.null(name)) fabric_table_conflict("Missing table name.", service)
  listed_schema <- fabric_table_field(record, c("schema", "schema_name"), "schema", service)
  raw <- fabric_table_metadata(record, "raw")
  metadata <- fabric_table_metadata(record, "schema_metadata")
  source <- fabric_table_binding(record, service)
  # Also recognize inventories saved before the shared reference was added.
  sql <- attr(raw, "fabric_sql_source", exact = TRUE)
  kusto <- attr(metadata, "fabric_kql_source", exact = TRUE)
  is_kql <- identical(source[["kind"]], "kql") || !is.null(kusto) ||
    (is.list(raw) && !is.null(raw[["DatabaseName"]]) && !is.null(raw[["TableName"]]))
  is_catalog <- (source[["kind"]] %||% "") %in% c("onelake", "sql") || !is.null(sql) ||
    (is.list(metadata) && !is.null(metadata[["item_id"]]))
  if ((service == "kql" && is_catalog) || (service != "kql" && is_kql)) {
    fabric_table_conflict("The table belongs to a different service.", service)
  }
  if (!is.null(source)) {
    if (!identical(name, source[["name"]]) ||
        (!is.null(listed_schema) && !identical(listed_schema, source[["schema"]])) ||
        (!is.null(schema) && !identical(schema, source[["schema"]]) &&
         !(identical(schema, "") && identical(source[["schema"]], "dbo")))) {
      fabric_table_conflict("The name or schema conflicts with the selected table.", service)
    }
    listed_schema <- source[["schema"]]
  }
  list(
    name = name, schema = schema %||% listed_schema, record = record,
    owner = source[["owner"]] %||% sql %||% kusto
  )
}
