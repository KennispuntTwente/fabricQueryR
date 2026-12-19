test_that("workspace identities agree across nested fields and explicit records", {
  item <- lakehouse_table_test_item()
  workspace <- list(id = item[["workspaceId"]], workspace_id = lakehouse_table_test_operation)
  local_mocked_bindings(.httr2_perform = function(...) stop("Unexpected HTTP request"))
  for (x in list(workspace, FabricWorkspace[["new"]](workspace))) {
    expect_error(onelake_resolve_target(x, item), class = "fabric_workspace_target_conflict")
    expect_error(fabric_job_run(item, workspace = x, token = "test"), class = "fabric_workspace_target_conflict")
    expect_error(
      fabric_warehouse_table(warehouse_write_test_warehouse(), "orders", workspace = x, token = "test"),
      class = "fabric_workspace_target_conflict"
    )
  }
  item[["properties"]][["workspaceId"]] <- toupper(item[["workspaceId"]])
  expect_identical(fabric_item_workspace_id(item), item[["workspaceId"]])
  expect_error(
    fabric_workspace_record_id(list(id = item[["workspaceId"]], id = lakehouse_table_test_operation)),
    class = "fabric_workspace_target_conflict"
  )
  item[["properties"]][["workspaceId"]] <- lakehouse_table_test_operation
  expect_error(onelake_resolve_target(NULL, item), class = "fabric_item_target_conflict")
  expect_error(fabric_job_run(item, token = "test"), class = "fabric_item_target_conflict")
  expect_error(
    fabric_validate_discovery_identity(list(properties = item[["properties"]]), item),
    class = "fabric_item_target_conflict"
  )
})

test_that("item workspace IDs agree across files, jobs, table reads and loads", {
  item <- lakehouse_table_test_item()
  workspace <- item[["workspaceId"]]
  other <- "cccccccc-1111-4111-8111-111111111111"
  httr2::local_mocked_responses(function(req) fail("unexpected request"))
  operations <- list(
    function(x) fabric_onelake_metadata(other, x, token = "test"),
    function(x) fabric_job_run(x, workspace = other, token = "test"),
    function(x) fabric_lakehouse_load_table(
      x, "orders", "Files/orders.csv", workspace = other, token = "test"
    )
  )
  for (field in c("workspaceId", "workspace_id")) {
    record <- item
    record[["workspaceId"]] <- NULL
    record[[field]] <- workspace
    for (x in list(record, FabricLakehouse[["new"]](record))) {
      expect_identical(onelake_resolve_target(NULL, x)[["workspace"]], workspace)
      for (operation in operations) expect_error(operation(x), "different workspace")
    }
  }
  item[["workspace_id"]] <- toupper(workspace)
  expect_identical(onelake_resolve_target(NULL, item)[["workspace"]], workspace)
  item[["workspace_id"]] <- other
  for (operation in operations) expect_error(operation(item), class = "fabric_item_target_conflict")
  warehouse <- warehouse_write_test_warehouse()
  warehouse[["workspace_id"]] <- warehouse[["workspaceId"]]
  warehouse[["workspaceId"]] <- NULL
  expect_error(
    fabric_warehouse_table(warehouse, "orders", workspace = other, token = "test"),
    "different workspace"
  )
})

test_that("catalog replies must describe the requested table before ownership is assigned", {
  item <- lakehouse_table_test_item()
  valid <- list(name = "orders", schema_name = "sales", catalog_name = "Curated.Lakehouse")
  record <- valid
  local_mocked_bindings(.httr2_json = function(...) record)
  lookup <- function() fabric_lakehouse_table(item, "orders", schema = "sales", token = "test")
  expect_identical(lookup()[["name"]], "orders")
  record[["catalog_name"]] <- toupper(item[["id"]])
  expect_identical(lookup()[["name"]], "orders")
  for (conflict in list(
    list(name = "ledger"), list(schema_name = "finance"),
    list(catalog_name = lakehouse_table_test_operation), list(catalog_name = "Other.Lakehouse")
  )) {
    record <- utils::modifyList(valid, conflict)
    expect_error(lookup(), class = "fabric_lakehouse_protocol_error")
  }
})

test_that("a similar field cannot change the schema after catalog validation", {
  item <- lakehouse_table_test_item()
  entry <- list(name = "orders", schema_name_old = "finance", full_name_old = "finance.orders")
  local_mocked_bindings(
    .fabric_lakehouse_fabric_inventory = function(...) list(),
    .httr2_json = function(req, ...) {
      expect_identical(httr2::url_parse(req[["url"]])[["query"]][["schema_name"]], "sales")
      if (grepl("/tables?", req[["url"]], fixed = TRUE)) list(tables = list(entry)) else entry
    },
    fabric_onelake_read_delta_table = function(...) list(...)
  )
  single <- fabric_lakehouse_table(item, "orders", schema = "sales", token = "test")
  listed <- fabric_lakehouse_tables(item, schema = "sales", detail = TRUE, token = function(...) "test")
  for (row in list(single, listed)) {
    expect_identical(row[["schema"]], "sales")
    expect_identical(row[["full_name"]], "sales.orders")
    expect_identical(fabric_lakehouse_read_table(item, row, token = "test")[["schema"]], "sales")
  }
})

test_that("a single unqualified Fabric table cannot replace a different schema's metadata", {
  item <- lakehouse_table_test_item("sales")
  path <- function(schema) {
    paste("https://onelake.dfs.fabric.microsoft.com", item[["workspaceId"]], item[["id"]],
          "Tables", schema, "orders", sep = "/")
  }
  candidate <- list(name = "orders", location = path("finance"), type = "Managed")
  entry <- list(name = "orders", schema_name = "sales", storage_location = path("sales"))
  local_mocked_bindings(
    .fabric_lakehouse_fabric_inventory = function(...) list(candidate),
    .httr2_json = function(...) list(tables = list(entry))
  )
  inventory <- function() {
    fabric_lakehouse_tables(item, schema = "sales", detail = FALSE, token = function(...) "test")
  }
  row <- inventory()
  expect_length(row[["fabric_raw"]][[1L]], 0L)
  expect_identical(row[["location"]], path("sales"))
  entry[["storage_location"]] <- path("finance")
  entry[["table_type"]] <- "External"
  expect_identical(inventory()[["fabric_raw"]][[1L]], candidate)
  candidate <- list(nameBackup = "orders", location = path("finance"))
  expect_length(inventory()[["fabric_raw"]][[1L]], 0L)
})

test_that("table listings, details and existence checks reject contradictory metadata", {
  item <- lakehouse_table_test_item()
  entry <- list(name = "orders", schema_name = "sales", catalog_name = item[["id"]])
  detail <- list(name = "ledger")
  local_mocked_bindings(
    .fabric_lakehouse_fabric_inventory = function(...) list(),
    .httr2_json = function(req, ...) {
      if (grepl("/tables?", req[["url"]], fixed = TRUE)) list(tables = list(entry)) else detail
    }
  )
  exists <- function() fabric_onelake_table_exists(item, "orders", schema = "sales", token = "test")
  inventory <- function(detail) {
    fabric_lakehouse_tables(item, schema = "sales", detail = detail, token = function(...) "test")
  }
  expect_true(exists())
  expect_error(inventory(TRUE), "conflicting name")
  entry[["schema_name"]] <- "finance"
  expect_error(exists(), "conflicting schema_name")
  expect_error(inventory(FALSE), "conflicting schema_name")
  entry[["schema_name"]] <- "sales"
  entry[["catalog_name"]] <- lakehouse_table_test_operation
  expect_error(exists(), "conflicting catalog_name")
})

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
      metadata <- list(item_id = item[["id"]], workspace_id = item[["workspaceId"]])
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
    schema_metadata = list(list(item_id = item[["id"]], workspace_id = item[["workspaceId"]]))
  )
  local_mocked_bindings(
    .httr2_collection = function(...) list(item),
    fabric_onelake_read_delta_table = function(...) list(...)
  )
  read <- function(token) fabric_lakehouse_read_table(
    "Curated.Lakehouse", row, workspace = item[["workspaceId"]], token = token
  )
  callback <- function(audience) "test"
  expect_identical(read(callback)[["lakehouse_name"]], item[["id"]])
  expect_error(read("storage"), class = "fabric_onelake_table_target_conflict")
  item[["id"]] <- lakehouse_table_test_operation
  expect_error(read(callback), class = "fabric_onelake_table_target_conflict")
})

test_that("a named external storage path cannot replace a GUID owner's local table", {
  item <- lakehouse_table_test_item()
  item[["workspaceDisplayName"]] <- "Team"
  row <- tibble::tibble(
    name = "orders", schema = "sales",
    schema_metadata = list(list(item_id = item[["id"]], workspace_id = item[["workspaceId"]])),
    location = "https://onelake.dfs.fabric.microsoft.com/Other/Remote.Lakehouse/Tables/finance/ledger"
  )
  local_mocked_bindings(fabric_onelake_read_delta_table = function(...) list(...))
  read <- fabric_lakehouse_read_table(item, row, token = "test")
  expect_identical(read[["table_path"]], "orders")
  expect_identical(read[["schema"]], "sales")
  row[["location"]] <- "https://onelake.dfs.fabric.microsoft.com/Team/Curated.Warehouse/Tables/finance/ledger"
  expect_identical(fabric_lakehouse_read_table(item, row, token = "test")[["table_path"]], "orders")
  row[["location"]] <- "https://onelake.dfs.fabric.microsoft.com/Team/Curated.Lakehouse/Tables/orders"
  expect_identical(fabric_lakehouse_read_table(item, row, token = "test")[["schema"]], "")
})

test_that("mirrored reads use the local name of a table with external storage", {
  local_mocked_bindings(fabric_onelake_read_delta_table = function(...) list(...))
  item <- mirrored_database_test_item()
  row <- tibble::tibble(
    name = "orders", schema = "sales",
    schema_metadata = list(list(item_id = item[["id"]], workspace_id = item[["workspaceId"]])),
    location = paste0(
      "https://onelake.dfs.fabric.microsoft.com/", item[["workspaceId"]], "/",
      "cccccccc-1111-4111-8111-111111111111/Tables/source/other_orders"
    )
  )
  read <- fabric_mirrored_database_read_table(item, row, token = "test")
  expect_identical(read[["table_path"]], "orders")
  expect_identical(read[["schema"]], "sales")
})

test_that("a local shortcut retains its catalog name and owner after projection", {
  lake <- lakehouse_table_test_item("sales")
  other <- lake
  other[["id"]] <- lakehouse_table_test_operation
  location <- function(item, path) {
    paste("https://onelake.dfs.fabric.microsoft.com", item[["workspaceId"]], item[["id"]], "Tables", path, sep = "/")
  }
  local_mocked_bindings(
    .httr2_json = function(...) list(
      name = "orders", schema_name = "sales", table_type = "External", storage_location = path
    ),
    fabric_onelake_read_delta_table = function(...) list(...)
  )
  for (path in c(location(lake, "private/ledger"), location(lake, "private/orders"),
                 location(other, "private/ledger"))) {
    row <- fabric_lakehouse_table(lake, "orders", token = "offline")
    row[["schema_metadata"]] <- NULL
    read <- fabric_lakehouse_read_table(lake, as.list(row), token = "offline")
    expect_identical(read[["table_path"]], "orders")
    expect_identical(read[["schema"]], "sales")
    expect_error(fabric_lakehouse_read_table(other, row, token = "offline"),
                 class = "fabric_onelake_table_target_conflict")
  }
})

test_that("Delta encodes literal percent sequences like the DFS client", {
  for (item in c("Test%20Case", "Test Case")) {
    target <- onelake_resolve_target("Team", item, "Tables/dbo/Orders", "Lakehouse")
    suffix <- sub("^https://[^/]+/Team/", "", onelake_path_url(target))
    expect_true(endsWith(fabric_delta_target_uri(target), suffix))
  }
})
