test_that("discovery, Lakehouse and OneLake accept named IDs without relaxing checks", {
  lake <- lakehouse_table_test_item()
  workspace <- c(prod = lake[["workspaceId"]])
  id <- c(prod = lake[["id"]])
  local_mocked_bindings(
    .httr2_json = function(...) lake,
    .fabric_lakehouse_load_submit = function(target, settings, ...) settings[["schema"]]
  )
  item <- fabric_item(workspace, id, type = c(prod = "Lakehouse"), detail = FALSE,
                      output = "list", token = "test")
  expect_identical(item[["id"]], lake[["id"]])
  expect_identical(
    fabric_lakehouse_load_table(id, "Orders", "Files/orders.parquet",
                                workspace = workspace, token = "test"),
    "dbo"
  )
  target <- onelake_resolve_target(workspace, lake, "Files")
  expect_identical(onelake_resolve_target(workspace, id, "Files"), target)
  records <- list(list(name = paste0(id, "/Files/orders.parquet")))
  expect_identical(onelake_list_tibble(records, target)[["path"]], "Files/orders.parquet")
  lake[["workspaceDisplayName"]] <- "Finance"
  expect_identical(onelake_resolve_target(c(prod = "Finance"), lake, "Files"), target)
  expect_error(onelake_resolve_target(c(prod = "finance"), lake, "Files"), "different workspace")
  expect_error(fabric_item(workspace, workspace, token = "test"), class = "fabric_item_target_conflict")
})

test_that("named GraphQL and KQL selectors still check the actual target", {
  api <- lakehouse_table_test_item()
  api[["type"]] <- "GraphQLApi"
  expect_identical(graphql_resolve_endpoint(api, c(prod = api[["workspaceId"]])),
                   graphql_resolve_endpoint(api))
  expect_error(graphql_resolve_endpoint(api, c(prod = api[["id"]])), "conflicts")
  expect_true(kusto_validate_database("Finance", c(prod = "finance")))
  tables <- list(Orders = list(Name = "Orders"))
  expect_identical(kusto_database_table_schema(tables, c(prod = "Orders"), "fabric_error"),
                   tables[["Orders"]])
  tables[["Orders"]][["Name"]] <- "orders"
  expect_error(kusto_database_table_schema(tables, c(prod = "Orders"), "fabric_error"),
               "different table")
})

test_that("job submission and status accept IDs selected from named vectors", {
  item <- job_test_item()
  workspace <- item[["workspaceId"]]
  id <- item[["id"]]
  location <- paste("/v1/workspaces", workspace, "items", id, "jobs/instances", job_test_id, sep = "/")
  local_mocked_bindings(.fabric_job_request = function(method, ...) {
    if (method == "POST") return(list(status_code = 202L, location = location))
    list(status_code = 200L, body = list(
      id = job_test_id, itemId = id, jobType = "Execute", status = "Completed"
    ))
  })
  job <- fabric_job_run(
    c(prod = id), workspace = c(prod = workspace),
    item_type = c(prod = "Notebook"), token = "test"
  )
  expect_identical(job[["id"]], job_test_id)
  status <- fabric_job_status(item = id, workspace = workspace, item_type = "Notebook",
                              job_instance_id = c(prod = job_test_id), token = "test")
  expect_identical(status[["status"]], "Completed")
})

test_that("named workspace and dataset IDs match a refresh Location", {
  location <- paste("/groups", pbi_refresh_workspace_id, "datasets", pbi_refresh_dataset_id,
                    "refreshes", pbi_refresh_id, sep = "/")
  local_mocked_bindings(.pbi_refresh_request = function(...) {
    list(status_code = 202L, location = location, request_id = pbi_refresh_id)
  })
  refresh <- fabric_pbi_refresh(
    workspace_id = c(prod = pbi_refresh_workspace_id), dataset_id = c(prod = pbi_refresh_dataset_id),
    mode = "enhanced", type = "Full", principal_type = "delegated", token = "test"
  )
  expect_identical(refresh[["id"]], pbi_refresh_id)
})

test_that("named shortcut values retain case-sensitive path and name checks", {
  record <- shortcut_test_onelake_record()
  httr2::local_mocked_responses(function(req) shortcut_test_response(record, 201L))
  create <- function(name) fabric_onelake_shortcut_create(
    shortcut_test_item(), "Files/shared", name,
    list(oneLake = list(workspaceId = c(prod = shortcut_test_target_workspace_id),
                        itemId = shortcut_test_target_item_id, path = "Tables/dbo/orders")),
    token = "test"
  )
  expect_identical(create(c(prod = "orders"))[["name"]], "orders")
  expect_error(create(c(prod = "Orders")), class = "fabric_shortcut_protocol_error")
})

test_that("a Location cannot change an operation's parents, even through an unscoped hop", {
  lake <- lakehouse_table_test_item()
  api <- "https://api.fabric.microsoft.com/v1"
  base <- paste(api, "workspaces", lake[["workspaceId"]], "lakehouses", lake[["id"]], sep = "/")
  scoped <- paste(base, "operations", lakehouse_table_test_operation, sep = "/")
  current <- paste0(base, "/tables/orders/load")
  urls <- function(location) {
    .fabric_operation_urls(lakehouse_table_test_operation, location, current, api, result_expected = FALSE)
  }
  expect_identical(urls(scoped)[["status_url"]], scoped)
  generic <- paste(api, "operations", lakehouse_table_test_operation, sep = "/")
  handle <- urls(generic)
  handle[[".scope"]] <- handle[["scope"]]
  handle[["api_base"]] <- api
  for (field in c(lake[["id"]], lake[["workspaceId"]])) {
    other <- sub(field, "aaaaaaaa-1111-4111-8111-111111111111", scoped, fixed = TRUE)
    expect_error(urls(other), class = "fabric_operation_protocol_error")
    reply <- httr2::response(status_code = 202L, url = generic, headers = list(Location = other))
    expect_error(.fabric_operation_update_urls(handle, reply), class = "fabric_operation_protocol_error")
  }
})

test_that("same-origin schedule pagination preserves workspace, item and job type", {
  item <- job_test_item()
  page <- paste("https://api.fabric.microsoft.com/v1/workspaces", item[["workspaceId"]],
                "items", item[["id"]], "jobs/RunNotebook/schedules", sep = "/")
  next_url <- paste0(page, "?continuationToken=x")
  expect_identical(.httr2_continuation_url(page, page, next_url), next_url)
  for (field in c(item[["id"]], item[["workspaceId"]], "RunNotebook")) {
    changed <- sub(field, lakehouse_table_test_operation, next_url, fixed = TRUE)
    expect_error(.httr2_continuation_url(page, page, changed),
                 class = "fabric_pagination_target_conflict")
  }
})

test_that("discovered GraphQL and Livy endpoints must match the record", {
  lake <- lakehouse_table_test_item()
  api <- list(id = lake[["id"]], workspaceId = lake[["workspaceId"]], type = "GraphQLApi")
  base <- paste("https://api.fabric.microsoft.com/v1/workspaces", lake[["workspaceId"]], sep = "/")
  graphql <- paste(base, "graphqlapis", api[["id"]], "graphql", sep = "/")
  livy <- paste(base, "lakehouses", lake[["id"]], "livyapi/versions/2023-12-01/sessions", sep = "/")
  for (field in c(lake[["id"]], lake[["workspaceId"]])) {
    api[["graphql_endpoint"]] <- sub(field, lakehouse_table_test_operation, graphql, fixed = TRUE)
    lake[["livy_url"]] <- sub(field, lakehouse_table_test_operation, livy, fixed = TRUE)
    expect_error(graphql_resolve_endpoint(api), class = "fabric_item_target_conflict")
    expect_error(fabric_livy_resolve_url(lake), class = "fabric_item_target_conflict")
  }
})
