# Bind each row separately: slicing and combining inventories must preserve
# the original target without changing the public columns or raw field names.
fabric_bind_table <- function(raw, kind, name, schema = NULL, owner) {
  attr(raw, "fabric_table_source") <- list(
    kind = kind, name = name, schema = schema, owner = owner
  )
  raw
}

fabric_table_conflict <- function(message, kql = FALSE) {
  .fabric_abort(
    paste(message, "Pass the table name explicitly to select by name."),
    class = c(
      if (kql) "fabric_kql_target_conflict" else "fabric_onelake_table_target_conflict",
      "fabric_table_target_conflict", "fabric_sql_table_error"
    )
  )
}

fabric_table_field <- function(record, fields, label, kql) {
  values <- Filter(Negate(is.null), record[intersect(fields, names(record))])
  if (!length(values)) return(NULL)
  for (value in values) {
    if (!is.character(value) || length(value) != 1L || is.na(value) || !nzchar(value)) {
      fabric_table_conflict(paste("Invalid", label, "in table record."), kql)
    }
  }
  if (length(unique(unlist(values, use.names = FALSE))) != 1L) {
    fabric_table_conflict(paste("Conflicting", label, "fields in table record."), kql)
  }
  values[[1L]]
}

# Normalize all supported row shapes before reducing a selection to a name.
# A bare name (or an unbound named list) can still use an explicit schema.
fabric_table_reference <- function(table, schema = NULL, kql = FALSE) {
  if (is.character(table)) return(list(name = table, schema = schema))
  record <- if (is.data.frame(table)) fabric_as_record(table) else table
  keys <- names(record)
  if (!is.list(record) || is.null(keys) || anyNA(keys) || any(!nzchar(keys)) ||
      anyDuplicated(keys) || (!is.null(record[["id"]]) &&
        (!is.null(record[["type"]]) || !is.null(record[["displayName"]])))) {
    fabric_table_conflict("Expected a table name or a single table record.", kql)
  }
  name <- fabric_table_field(record, c("name", "table", "displayName"), "table name", kql)
  if (is.null(name)) fabric_table_conflict("Missing table name.", kql)
  listed_schema <- fabric_table_field(record, c("schema", "schema_name"), "schema", kql)
  raw <- fabric_table_metadata(record, "raw")
  metadata <- fabric_table_metadata(record, "schema_metadata")
  source <- attr(raw, "fabric_table_source", exact = TRUE)
  # Also recognize inventories saved before the shared reference was added.
  sql <- attr(raw, "fabric_sql_source", exact = TRUE)
  kusto <- attr(metadata, "fabric_kql_source", exact = TRUE)
  is_kql <- identical(source$kind, "kql") || !is.null(kusto) ||
    (is.list(raw) && !is.null(raw[["DatabaseName"]]) && !is.null(raw[["TableName"]]))
  is_catalog <- (source$kind %||% "") %in% c("onelake", "sql") || !is.null(sql) ||
    (is.list(metadata) && !is.null(metadata[["item_id"]]))
  if (is_kql && !is.null(kusto) && !is.null(source) && !identical(kusto, source$owner)) {
    fabric_table_conflict("Conflicting KQL owners in the table metadata.", kql)
  }
  if ((kql && is_catalog) || (!kql && is_kql)) {
    fabric_table_conflict("The table belongs to a different service.", kql)
  }
  if (!is.null(source)) {
    if (!identical(name, source$name) ||
        (!is.null(listed_schema) && !identical(listed_schema, source$schema)) ||
        (!is.null(schema) && !identical(schema, source$schema) &&
         !(identical(schema, "") && identical(source$schema, "dbo")))) {
      fabric_table_conflict("The name or schema conflicts with the selected table.", kql)
    }
    listed_schema <- source$schema
  }
  list(
    name = name, schema = schema %||% listed_schema, record = record,
    owner = source$owner %||% sql %||% kusto
  )
}
