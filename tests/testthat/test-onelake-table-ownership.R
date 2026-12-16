test_that("catalog lookups and reads check the selected row's item and workspace", {
  local_mocked_bindings(
    fabric_sql_require_backend = function(...) invisible(TRUE),
    fabric_sql_query = function(...) fail("unexpected SQL query"),
    fabric_onelake_read_delta_table = function(...) fail("unexpected Delta read")
  )
  httr2::local_mocked_responses(function(req) fail("unexpected table lookup"))
  other <- "cccccccc-1111-4111-8111-111111111111"
  check <- function(item, lookup, read) {
    for (field in c("item_id", "workspace_id")) {
      metadata <- list(item_id = item$id, workspace_id = item$workspaceId)
      metadata[[field]] <- other
      row <- tibble::tibble(name = "orders", schema = "sales", schema_metadata = list(metadata))
      for (action in list(lookup, read, fabric_onelake_table_exists)) {
        expect_error(
          action(item, row, schema = "sales", token = "test"),
          class = "fabric_onelake_table_target_conflict"
        )
      }
    }
  }
  check(lakehouse_table_test_item(), fabric_lakehouse_table, fabric_lakehouse_read_table)
  check(warehouse_write_test_warehouse(), fabric_warehouse_table, fabric_warehouse_read_table)
  check(
    mirrored_database_test_item(), fabric_mirrored_database_table,
    fabric_mirrored_database_read_table
  )
})

test_that("Lakehouse display names must resolve to the table's catalog owner", {
  item <- lakehouse_table_test_item()
  row <- tibble::tibble(
    name = "orders", schema = "sales",
    schema_metadata = list(list(item_id = item$id, workspace_id = item$workspaceId))
  )
  local_mocked_bindings(
    .httr2_collection = function(...) list(item),
    fabric_onelake_read_delta_table = function(...) list(...)
  )
  read <- function(token) fabric_lakehouse_read_table(
    "Curated.Lakehouse", row, workspace = item$workspaceId, token = token
  )
  callback <- function(audience) "test"
  expect_identical(read(callback)$lakehouse_name, item$id)
  expect_error(read("storage"), class = "fabric_onelake_table_target_conflict")
  item$id <- lakehouse_table_test_operation
  expect_error(read(callback), class = "fabric_onelake_table_target_conflict")
})

test_that("a named external storage path cannot replace a GUID owner's local table", {
  item <- lakehouse_table_test_item()
  item$workspaceDisplayName <- "Team"
  row <- tibble::tibble(
    name = "orders", schema = "sales",
    schema_metadata = list(list(item_id = item$id, workspace_id = item$workspaceId)),
    location = "https://onelake.dfs.fabric.microsoft.com/Other/Remote.Lakehouse/Tables/finance/ledger"
  )
  local_mocked_bindings(fabric_onelake_read_delta_table = function(...) list(...))
  read <- fabric_lakehouse_read_table(item, row, token = "test")
  expect_identical(read$table_path, "orders")
  expect_identical(read$schema, "sales")
  row$location <- "https://onelake.dfs.fabric.microsoft.com/Team/Curated.Warehouse/Tables/finance/ledger"
  expect_identical(fabric_lakehouse_read_table(item, row, token = "test")$table_path, "orders")
  row$location <- "https://onelake.dfs.fabric.microsoft.com/Team/Curated.Lakehouse/Tables/orders"
  expect_identical(fabric_lakehouse_read_table(item, row, token = "test")$schema, "")
})

test_that("mirrored reads use the local name of a table with external storage", {
  local_mocked_bindings(fabric_onelake_read_delta_table = function(...) list(...))
  item <- mirrored_database_test_item()
  row <- tibble::tibble(
    name = "orders", schema = "sales",
    schema_metadata = list(list(item_id = item$id, workspace_id = item$workspaceId)),
    location = paste0(
      "https://onelake.dfs.fabric.microsoft.com/", item$workspaceId, "/",
      "cccccccc-1111-4111-8111-111111111111/Tables/source/other_orders"
    )
  )
  read <- fabric_mirrored_database_read_table(item, row, token = "test")
  expect_identical(read$table_path, "orders")
  expect_identical(read$schema, "sales")
})
