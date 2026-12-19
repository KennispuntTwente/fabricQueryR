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
