test_that("KQL aliases and the endpoints used to check and load a table must agree", {
  db <- list(
    id = "sales", type = "KQLDatabase", displayName = "Sales", workspaceId = "team",
    properties = list(
      queryServiceUri = "https://alpha.kusto.fabric.microsoft.com",
      ingestionServiceUri = "https://ingest-alpha.kusto.fabric.microsoft.com"
    )
  )
  query <- function(x) kusto_resolve_target(x)
  ingest <- function(x) kusto_resolve_ingestion_target(x, NULL, "Orders")
  check <- function(x, other = NULL) kusto_write_management_target(x, ingest(x), other)
  db[["database_name"]] <- "Other"
  for (operation in list(query, ingest, check)) {
    expect_error(operation(db), class = "fabric_kql_target_conflict")
  }
  db[["database_name"]] <- "Sales"
  db[["query_service_uri"]] <- "https://beta.kusto.fabric.microsoft.com"
  expect_error(query(db), class = "fabric_kql_target_conflict")
  expect_error(check(db), class = "fabric_kql_target_conflict")
  db[["query_service_uri"]] <- "https://ALPHA.kusto.fabric.microsoft.com:443/v1/rest/query"
  db[["ingestion_service_uri"]] <- "https://ingest-beta.kusto.fabric.microsoft.com"
  expect_error(ingest(db), class = "fabric_kql_target_conflict")
  db[["ingestion_service_uri"]] <- NULL
  expect_identical(check(db)[["database"]], "Sales")
  other <- db
  other[["workspaceId"]] <- "another-team"
  expect_error(check(db, other), class = "fabric_kql_target_conflict")
  db[["properties"]][["ingestionServiceUri"]] <- "https://ingest-beta.kusto.fabric.microsoft.com"
  expect_error(check(db), class = "fabric_kql_target_conflict")
})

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
  for (database in list("Other", other, c(db[["id"]], other))) {
    expect_error(fabric_kql_tables(db, detail = FALSE, token = "offline"),
                 class = "fabric_kql_tables_protocol_error")
  }
  database <- toupper(db[["id"]])
  expect_identical(fabric_kql_tables(db, detail = FALSE, token = "offline")[["database"]], "Events")
  tables <- list(Orders = list(Name = "Ledger"))
  for (entry in list(
    list(Other = list(Name = "Other")), list(Events = list(Name = "Other")),
    list(Events = list(Name = other)), list(Events = list(Name = db[["id"]], PrettyName = "Other"))
  )) {
    expect_error(kusto_database_schema_tables(list(Databases = entry), "Events", "bad_schema", db[["id"]]),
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

test_that("a lightweight database must match the ingestion's original item and workspace", {
  db <- list(
    id = "aaaaaaaa-1111-4111-8111-111111111111", type = "KQLDatabase", displayName = "Events",
    workspaceId = "cccccccc-3333-4333-8333-333333333333",
    ingestion_service_uri = "https://ingest-alpha.kusto.fabric.microsoft.com"
  )
  calls <- 0L
  local_mocked_bindings(
    kusto_ingestion_submit = function(...) list(operation_id = "test_op"),
    .httr2_perform = function(req, ...) {
      calls <<- calls + 1L
      kusto_ingestion_test_response(kusto_ingestion_test_status(succeeded = 1L))
    }
  )
  handle <- fabric_kql_ingest(db, "Orders", "https://example.test/test.csv", format = "csv", token = "offline")
  db[["ingestion_service_uri"]] <- NULL
  db[["id"]] <- toupper(db[["id"]])
  status <- FabricKqlDatabase[["new"]](db)[["ingestion_status"]](handle)
  expect_identical(status[["state"]], "Succeeded")
  for (field in c("id", "workspaceId")) {
    other <- db
    other[[field]] <- "bbbbbbbb-2222-4222-8222-222222222222"
    expect_error(FabricKqlDatabase[["new"]](other)[["ingestion_wait"]](status), class = "fabric_kql_target_conflict")
  }
  status[["operation_id"]] <- "other"
  expect_error(fabric_kql_ingestion_status(status), "different operations")
  expect_identical(calls, 1L)
})

test_that("nested sources cannot silently lose rows or repeat generated IDs under set.seed", {
  sources <- data.frame(url = paste0("https://example.test/", c("one.csv", "two.csv")))
  normalize <- function(x) kusto_ingestion_sources(x, NULL, NULL)
  expect_length(normalize(sources), 2L)
  expect_length(normalize(list(sources[1, , drop = FALSE])), 1L)
  expect_error(normalize(list(sources)), "exactly one row")
  expect_error(normalize(list(sources[0, , drop = FALSE])), "exactly one row")
  id <- function(url) withr::with_seed(42, normalize(url)[[1]][["source_id"]])
  expect_false(identical(id(sources[["url"]][1]), id(sources[["url"]][2])))
})
