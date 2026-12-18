test_that("KQL validates database identifiers before labelling a listing", {
  db <- list(
    id = "aaaaaaaa-1111-4111-8111-111111111111", type = "KQLDatabase", displayName = "Events",
    query_service_uri = "https://alpha.kusto.fabric.microsoft.com"
  )
  other <- "bbbbbbbb-2222-4222-8222-222222222222"
  local_mocked_bindings(kusto_execute_management = function(...) {
    list(tables = list(tibble::tibble(
      TableName = "Orders", DatabaseName = database, Folder = "", DocString = ""
    )))
  })
  for (database in list("Other", other, c(db$id, other))) {
    expect_error(fabric_kql_tables(db, detail = FALSE, token = "offline"),
                 class = "fabric_kql_tables_protocol_error")
  }
  database <- toupper(db$id)
  expect_identical(fabric_kql_tables(db, detail = FALSE, token = "offline")$database, "Events")
  tables <- list(Orders = list(Name = "Ledger"))
  for (entry in list(
    list(Other = list(Name = "Other")), list(Events = list(Name = "Other")),
    list(Events = list(Name = other)), list(Events = list(Name = db$id, PrettyName = "Other"))
  )) {
    expect_error(kusto_database_schema_tables(list(Databases = entry), "Events", "bad_schema", db$id),
                 class = "bad_schema")
  }
  expect_error(kusto_database_table_schema(tables, "Orders", "bad_schema"), class = "bad_schema")
  expect_error(kusto_database_table_schema(tables, "Ledger", "bad_schema"), class = "bad_schema")
})

test_that("write preflight checks both table names before using the columns", {
  local_mocked_bindings(kusto_export_management = function(...) {
    list(tables = list(tibble::tibble(
      TableName = outer,
      Schema = sprintf('{"Name":"%s","OrderedColumns":[{"Name":"id","CslType":"int"}]}', inner)
    )))
  })
  for (outer in c("Orders", "Ledger")) {
    for (inner in c("Orders", "Ledger")) {
      if (outer == "Orders" && inner == "Orders") next
      expect_error(kusto_write_table_schema(list(), "Orders", NULL, NULL),
                   class = "fabric_kql_schema_error")
    }
  }
})

test_that("progressive fragments cannot replace a complete DataTable", {
  hdr <- list(FrameType = "DataSetHeader", Version = "v2.0", IsProgressive = TRUE)
  complete <- list(FrameType = "DataTable", TableId = 1L, TableKind = "PrimaryResult",
                   TableName = "Orders", Columns = list(list(ColumnName = "value", ColumnType = "int")),
                   Rows = list(list(12L)))
  fragment <- list(FrameType = "TableFragment", TableId = 1L, FieldCount = 1L,
                   TableFragmentType = "DataReplace", Rows = list(list(99L)))
  expect_error(
    kusto_parse_response(list(hdr, complete, fragment, kusto_test_completion())),
    "without a TableHeader"
  )
})
