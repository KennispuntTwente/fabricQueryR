test_that("catalog enrichment cannot overwrite a contradictory workspace", {
  entry <- lakehouse_table_test_item()
  entry$hierarchy <- list(workspace = list(id = toupper(entry$workspaceId), displayName = "Team"))
  expect_identical(.fabric_catalog_entry(entry, "list")$workspaceId, toupper(entry$workspaceId))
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
  expect_identical(create("GenerateUniqueName")$name, "orders_1")
})
