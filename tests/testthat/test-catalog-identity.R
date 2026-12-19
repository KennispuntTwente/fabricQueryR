test_that("catalog enrichment cannot overwrite a contradictory workspace", {
  entry <- lakehouse_table_test_item()
  entry[["hierarchy"]] <- list(workspace = list(id = toupper(entry[["workspaceId"]]), displayName = "Team"))
  expect_identical(.fabric_catalog_entry(entry, "list")[["workspaceId"]], toupper(entry[["workspaceId"]]))
  for (field in c("workspaceId", "workspace_id")) {
    wrong <- entry
    wrong[[field]] <- lakehouse_table_test_operation
    expect_error(.fabric_catalog_entry(wrong, "list"), class = "fabric_catalog_protocol_error")
  }
})

test_that("shortcut responses respect the requested path and name policy", {
  local_mocked_bindings(.httr2_json = function(...) reply)
  item <- shortcut_test_item()
  get_shortcut <- function() fabric_onelake_shortcut_get(item, "Files/shared", "orders", token = "offline")
  create <- function(policy) {
    fabric_onelake_shortcut_create(
      item, "Files/shared", "orders", shortcut_test_target(),
      target_path = "Tables/dbo/orders", token = "offline", conflict_policy = policy
    )
  }
  reply <- shortcut_test_onelake_record(path = "Files/other")
  expect_error(get_shortcut(), class = "fabric_shortcut_protocol_error")
  expect_error(create("GenerateUniqueName"), class = "fabric_shortcut_protocol_error")
  reply <- shortcut_test_onelake_record(name = "orders_1")
  expect_error(get_shortcut(), class = "fabric_shortcut_protocol_error")
  expect_error(create("Abort"), class = "fabric_shortcut_protocol_error")
  expect_identical(create("GenerateUniqueName")[["name"]], "orders_1")
})

test_that("discovery cannot substitute a similarly prefixed field for an ID or endpoint", {
  withr::local_options(list(warnPartialMatchDollar = TRUE))
  expect_null(fabric_as_record(list(identifier = catalog_test_item_id)))
  expect_null(fabric_item_workspace_id(list(
    propertiesBackup = list(workspaceId = catalog_test_workspace_id)
  )))
  lake <- lakehouse_table_test_item()
  lake[["properties"]] <- list(
    defaultSchemaBackup = "other",
    sqlEndpointProperties = list(
      identifier = catalog_test_item_id, connectionStringOld = "old.example"
    )
  )
  result <- fabric_add_derived_targets(lake, .fabric_api_base)
  expect_null(result[["default_schema"]])
  expect_null(result[["sql_endpoint_id"]])
  expect_null(result[["sql_server"]])
  local_mocked_bindings(.httr2_json = function(...) fail("unexpected SQL endpoint lookup"))
  private <- "https://workspace.z13.api.fabric.microsoft.com/v1"
  expect_identical(fabric_enrich_private_sql_target(lake, NULL, private), lake)
})

test_that("catalog searches require exact item and workspace identity fields", {
  withr::local_options(list(warnPartialMatchDollar = TRUE))
  local_mocked_bindings(.httr2_json = function(...) list(value = list(entry)))
  for (field in c("id", "type", "displayName", "hierarchy")) {
    entry <- catalog_test_entry()
    names(entry)[names(entry) == field] <- paste0(field, "Backup")
    expect_error(fabric_catalog_search(token = "offline"), class = "fabric_catalog_protocol_error")
  }
  entry <- catalog_test_entry()
  names(entry[["hierarchy"]][["workspace"]])[1] <- "identifier"
  expect_error(fabric_catalog_search(token = "offline"), class = "fabric_catalog_protocol_error")
  entry <- catalog_test_entry()
  names(entry[["hierarchy"]]) <- "workspaceBackup"
  expect_error(fabric_catalog_search(token = "offline"), class = "fabric_catalog_protocol_error")
})

test_that("context enrichment ignores similarly named workspace fields", {
  withr::local_options(list(warnPartialMatchDollar = TRUE))
  item <- list(
    id = catalog_test_item_id, type = "Notebook", displayName = "Test",
    workspaceIdentifier = catalog_test_item_id, workspaceTypeOld = "Personal",
    workspaceApiEndpointOld = "https://old.example"
  )
  for (alias in list(NULL, catalog_test_workspace_id)) {
    item[["workspace_id"]] <- alias
    result <- fabric_item(catalog_test_workspace_id, item, detail = FALSE,
                          output = "list", token = "offline")
    expect_identical(result[["workspaceId"]], catalog_test_workspace_id)
    expect_identical(result[["workspaceIdentifier"]], catalog_test_item_id)
    expect_null(result[["workspaceType"]])
    expect_null(result[["workspaceApiEndpoint"]])
  }
})
