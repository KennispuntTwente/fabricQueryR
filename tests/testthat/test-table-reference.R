test_that("a table selection retains its owner across catalogs and row conversions", {
  lake <- lakehouse_table_test_item("sales")
  wh <- warehouse_write_test_warehouse()
  db <- list(
    id = "ffffffff-6666-4666-8666-666666666666", type = "KQLDatabase", displayName = "Events",
    query_service_uri = "https://alpha.kusto.fabric.microsoft.com"
  )
  b <- "bbbbbbbb-2222-4222-8222-222222222222"
  # Each inventory lists Orders. Change the destination IDs and SQL catalog.
  mirror <- mirrored_database_test_item()
  mirror[["id"]] <- "33333333-3333-4333-8333-333333333333"
  mirror[["one_lake_tables_path"]] <- NULL
  alt <- function(record, id) {
    record[["id"]] <- id
    record
  }
  other_lake <- alt(lake, b)
  other_mirror <- alt(mirror, "44444444-4444-4444-8444-444444444444")
  other_wh <- alt(wh, "55555555-5555-4555-8555-555555555555")
  other_wh[["sql_database"]] <- other_wh[["displayName"]] <- "WarehouseB"
  other_db <- alt(db, "66666666-6666-4666-8666-666666666666")
  other_db[["query_service_uri"]] <- "https://beta.kusto.fabric.microsoft.com"
  hit <- function(...) "used"
  local_mocked_bindings(
    .httr2_json = function(...) list(name = "Orders", schema_name = "sales"),
    fabric_sql_require_backend = function(...) NULL,
    fabric_sql_query = function(sql, ...) {
      if (!grepl("INFORMATION_SCHEMA", sql)) return(hit())
      tibble::tibble(schema_name = "sales", object_name = "Orders", object_type = "BASE TABLE")
    },
    fabric_onelake_read_delta_table = hit,
    fabric_kql_query = hit,
    kusto_execute_management = function(...) list(tables = list(tibble::tibble(
      TableName = "Orders", DatabaseName = db[["id"]], Folder = "", DocString = ""
    )))
  )
  rows <- list(
    Lake = fabric_lakehouse_table(lake, "Orders", schema = "sales", token = "offline"),
    WH = fabric_warehouse_table(wh, "Orders", schema = "sales", token = "offline"),
    Mirror = fabric_mirrored_database_table(mirror, "Orders", schema = "sales", token = "offline"),
    SQLitem = fabric_sql_tables(wh, detail = FALSE),
    SQLtext = fabric_sql_tables(wh[["sql_server"]], database = wh[["sql_database"]], detail = FALSE),
    KQL = fabric_kql_tables(db, detail = FALSE, token = "offline")
  )
  local_mocked_bindings(.fabric_onelake_table_detail = hit, .fabric_onelake_exists = hit)
  readers <- function(l, h, m, d) list(
    Lake = function(x) fabric_lakehouse_read_table(l, x, token = "offline"),
    WH = function(x) fabric_warehouse_read_table(h, x, token = "offline"),
    Mirror = function(x) fabric_mirrored_database_read_table(m, x, token = "offline"),
    SQLitem = function(x) fabric_sql_read_table(h, x, token = "offline"),
    SQLtext = function(x) fabric_sql_read_table(h[["sql_server"]], x, database = h[["sql_database"]], token = "offline"),
    KQL = function(x) fabric_kql_read_table(d, x, token = "offline"),
    Detail = function(x) fabric_lakehouse_table(l, x, token = "offline"),
    Exists = function(x) fabric_onelake_table_exists(l, x, token = "offline"))
  own <- readers(lake, wh, mirror, db)

  foreign <- readers(other_lake, other_wh, other_mirror, other_db)
  for (label in names(rows)) {
    full <- rows[[label]]
    projected <- full
    projected[["raw"]] <- NULL
    forms <- list(full, as.list(full), projected, as.list(projected))
    if (label %in% c("Lake", "WH", "Mirror")) {
      forms <- c(forms, list(full[["raw"]][[1L]]))
    }
    for (row in forms) {
      expect_identical(own[[label]](row), "used")
      for (dest in names(foreign)) {
        expect_error(
          foreign[[dest]](row),
          class = if (dest == "KQL") "fabric_kql_target_conflict" else "fabric_onelake_table_target_conflict",
          info = paste(label, "to", dest)
        )
      }
    }
  }
  raw <- rows[["WH"]][["raw"]][[1L]]
  raw[["catalog_name"]] <- wh[["id"]]
  expect_identical(own[["WH"]](raw), "used")
  expect_error(fabric_warehouse_read_table(wh, raw, schema = "finance", token = "offline"),
               class = "fabric_table_target_conflict")
  raw[["name"]] <- "Ledger"
  expect_error(own[["WH"]](raw), class = "fabric_table_target_conflict")
  expect_identical(own[["Detail"]](rows[["Lake"]]), "used")
  schemas <- c(prod = "sales", other = "finance")
  expect_identical(
    fabric_lakehouse_read_table(lake, rows[["Lake"]], schema = schemas["prod"], token = "offline"),
    "used"
  )
  expect_error(
    fabric_lakehouse_read_table(lake, rows[["Lake"]], schema = schemas["other"], token = "offline"),
    class = "fabric_table_target_conflict"
  )
  expect_identical(own[["Exists"]](rows[["Lake"]]), "used")
  expect_identical(own[["SQLitem"]](rows[["WH"]]), "used")
  expect_identical(own[["SQLtext"]](rows[["SQLitem"]]), "used")
  expect_identical(own[["WH"]](rows[["SQLtext"]]), "used")
  expect_identical(own[["KQL"]](rows[["Lake"]][["name"]]), "used")
  expect_error(own[["SQLitem"]](FabricLakehouse[["new"]](lake)), class = "fabric_table_target_conflict")
  expect_error(own[["Lake"]](as.list(rows[["KQL"]])), class = "fabric_table_target_conflict")
  expect_error(own[["Mirror"]](list(name = "Orders", schema = "sales", schema_name = "other")),
               class = "fabric_table_target_conflict")
})

test_that("SQL selections bind the effective database, port and table", {
  wh <- warehouse_write_test_warehouse()
  local_mocked_bindings(
    fabric_sql_require_backend = function(...) NULL,
    fabric_sql_query = function(sql, ...) {
      if (!grepl("INFORMATION_SCHEMA", sql)) return(sql)
      tibble::tibble(schema_name = "sales", object_name = "Orders", object_type = "BASE TABLE")
    }
  )
  a <- fabric_sql_tables(wh, detail = FALSE)
  b <- fabric_sql_tables(wh, database = "Alternate", detail = FALSE)
  rows <- rbind(a, b)
  read <- function(row, ...) fabric_sql_read_table(wh, row, ...)
  expect_identical(read(rows[2, ], database = "Alternate"), "SELECT * FROM [sales].[Orders]")
  databases <- c(prod = wh[["sql_database"]], test = "Alternate")
  expect_identical(read(a, schema = c(prod = "sales")), "SELECT * FROM [sales].[Orders]")
  expect_identical(read(b, database = databases["test"]), "SELECT * FROM [sales].[Orders]")
  named <- fabric_sql_tables(wh, database = databases["prod"], detail = FALSE)
  expect_identical(read(named), "SELECT * FROM [sales].[Orders]")
  expect_error(read(a, database = databases["test"]), class = "fabric_table_target_conflict")
  expect_error(read(rows[1, ], database = "Alternate"), class = "fabric_table_target_conflict")
  expect_error(read(as.list(rows[2, ])), class = "fabric_table_target_conflict")
  expect_error(fabric_warehouse_read_table(wh, b, token = "offline"), class = "fabric_table_target_conflict")
  mixed <- a
  mixed[["columns"]] <- b[["columns"]]
  expect_error(read(mixed), class = "fabric_table_target_conflict")
  expect_error(read(a, port = 1444L), class = "fabric_table_target_conflict")
  expect_error(read(a, schema = "other"), class = "fabric_table_target_conflict")
  expect_error(read(list(name = "Orders", table = "Ledger")), class = "fabric_table_target_conflict")
  a[["name"]] <- "Ledger"
  expect_error(read(a), class = "fabric_table_target_conflict")
})

test_that("legacy metadata still identifies a selection after a package upgrade", {
  wh <- warehouse_write_test_warehouse()
  owner <- list(workspace_id = wh[["workspaceId"]], item_id = wh[["id"]])
  sql <- list(name = "Orders", raw = structure(list(), fabric_sql_source = owner))
  kql <- list(name = "Orders", schema_metadata = structure(list(), fabric_kql_source = list(
    url = "https://alpha.kusto.fabric.microsoft.com/v2/rest/query", database = "Events"
  )))
  local_mocked_bindings(fabric_sql_query = function(sql, ...) sql)
  expect_identical(fabric_sql_read_table(wh, sql), "SELECT * FROM [dbo].[Orders]")
  expect_error(fabric_sql_read_table(wh, kql), class = "fabric_table_target_conflict")
  expect_error(fabric_sql_read_table(wh[["sql_server"]], sql), class = "fabric_table_target_conflict")
  external <- list(name = "Orders", type = "External", schema = "sales",
                   location = "https://onelake.dfs.fabric.microsoft.com/Team/A.Lakehouse/Tables/Orders")
  expect_error(fabric_lakehouse_read_table("A", external, workspace = "Team", token = "offline"),
               class = "fabric_table_target_conflict")
})
