test_that("a matching job instance ID cannot override a conflicting parent", {
  nb <- job_test_item()
  location <- paste("/v1/workspaces", nb[["workspaceId"]], "items", nb[["id"]],
                    "jobs/instances", job_test_id, sep = "/")
  local_mocked_bindings(
    .httr2_collection = function(...) list(),
    .fabric_job_request = function(...) list(
      status_code = 202L, location = url, body = body
    )
  )
  body <- list(id = job_test_id, itemId = nb[["id"]], jobType = "Execute")
  run <- function() fabric_job_run(nb, token = "offline")
  for (field in c(nb[["id"]], nb[["workspaceId"]])) {
    url <- sub(field, operation_test_id, location, fixed = TRUE)
    error <- expect_error(run(), class = "fabric_job_accepted_unresolved")
    expect_true(error[["accepted"]])
  }
  url <- location
  expect_identical(run()[["id"]], job_test_id)
  for (key in c("workspaceId", "itemId", "jobType")) {
    body <- list(id = job_test_id)
    body[[key]] <- operation_test_id
    expect_error(run(), class = "fabric_job_accepted_unresolved")
  }
})

test_that("notebook defaults check both roles before creating the payload", {
  httr2::local_mocked_responses(function(req) fail("unexpected request"))
  run <- function(lake, workspace = NULL) {
    fabric_job_run(job_test_item(), default_lakehouse = lake,
                   default_lakehouse_workspace = workspace, token = "offline")
  }
  warehouse <- warehouse_write_test_warehouse()
  expect_error(run(warehouse), "must be a Lakehouse")
  expect_error(run(FabricWarehouse[["new"]](warehouse)), "must be a Lakehouse")
  expect_error(run(lakehouse_table_test_item(), warehouse), "must be a workspace")
})

test_that("Power BI checks both group and dataset in refresh Locations", {
  h <- pbi_refresh_test_handle()
  location <- paste("/v1.0/myorg/groups", h[["workspace_id"]], "datasets", h[["dataset_id"]],
                    "refreshes", h[["id"]], sep = "/")
  for (field in c(h[["workspace_id"]], h[["dataset_id"]])) {
    response <- list(location = sub(field, operation_test_id, location, fixed = TRUE), request_id = h[["id"]])
    expect_error(.pbi_refresh_response_id(response, h), class = "fabric_pbi_refresh_protocol_error")
  }
  expect_identical(.pbi_refresh_response_id(list(location = location), h), h[["id"]])
})

test_that("a refresh detail cannot cancel an inconsistent embedded handle", {
  h <- pbi_refresh_test_handle()
  local_mocked_bindings(.pbi_refresh_request = function(...) fail("unexpected cancellation"))
  for (key in c("id", "dataset_id", "workspace_id", "my_workspace")) {
    detail <- .pbi_refresh_detail(list(requestId = h[["id"]], status = "Unknown"), h, 202L)
    detail[["refresh"]][[key]] <- if (key == "my_workspace") TRUE else operation_test_id
    expect_error(fabric_pbi_refresh_cancel(detail), class = "fabric_pbi_refresh_protocol_error")
  }
})

test_that("a created schedule must match its Location and the requested target", {
  withr::local_options(list(warnPartialMatchDollar = TRUE))
  item <- scheduler_test_item()
  body <- scheduler_test_response(id = "aaaaaaaa-1111-4111-8111-111111111111")
  path <- paste("/v1/workspaces", item[["workspaceId"]], "items", item[["id"]], "jobs/RunNotebook",
                "schedules", toupper(body[["id"]]), sep = "/")
  local_mocked_bindings(.fabric_job_request = function(...) {
    list(status_code = 201L, location = location, body = body)
  })
  create <- function() fabric_job_schedule_create(item, scheduler_test_configuration(),
                                                  enabled = FALSE, token = "offline")
  location <- paste0("https://api.fabric.microsoft.com", path, "/?version=1")
  expect_identical(create()[["id"]], body[["id"]])
  for (field in c(toupper(body[["id"]]), item[["workspaceId"]], item[["id"]], "RunNotebook", "schedules")) {
    location <- sub(field, operation_test_id, path, fixed = TRUE)
    err <- expect_error(create(), class = "fabric_job_schedule_protocol_error")
    expect_true(err[["accepted"]])
  }
  location <- NULL
  expect_identical(create()[["id"]], body[["id"]])
  names(body)[1L] <- "identifier"
  expect_error(create(), class = "fabric_job_schedule_protocol_error")
})

test_that("a parent or unrelated GUID cannot become a job instance ID", {
  nb <- job_test_item()
  parent <- paste("/v1/workspaces", nb[["workspaceId"]], "notebooks", nb[["id"]], sep = "/")
  local_mocked_bindings(
    .httr2_collection = function(...) list(),
    .fabric_job_request = function(...) list(status_code = 202L, location = location)
  )
  run <- function() fabric_job_run(nb, token = "offline")
  for (location in c(parent, paste0(parent, "/?beta=false"), paste0("/operations/", job_test_id))) {
    err <- expect_error(run(), class = "fabric_job_accepted_unresolved")
    expect_true(err[["accepted"]])
  }
  location <- paste0(parent, "/jobs/execute/instances/", job_test_id, "?beta=true")
  expect_identical(run()[["id"]], job_test_id)
  expect_error(.fabric_job_history_instance(list(identifier = job_test_id), list()), "instance ID")
})

test_that("Power BI requires a refresh resource when it supplies a Location", {
  h <- pbi_refresh_test_handle()
  parent <- paste("/v1.0/myorg/groups", h[["workspace_id"]], "datasets", h[["dataset_id"]], sep = "/")
  for (location in c(parent, paste0(parent, "/?beta=false"), paste0("/operations/", h[["id"]]))) {
    err <- expect_error(.pbi_refresh_response_id(list(location = location), h),
                        class = "fabric_pbi_refresh_protocol_error")
    expect_true(err[["accepted"]])
  }
  expect_identical(.pbi_refresh_response_id(list(request_id = h[["id"]]), h), h[["id"]])
  location <- paste0(parent, "/refreshes/", h[["id"]], "/?detail=true")
  expect_identical(.pbi_refresh_response_id(list(location = location), h), h[["id"]])
})

test_that("history recovery needs the exact activity ID and the submitted owner", {
  withr::local_options(list(warnPartialMatchDollar = TRUE, fabricqueryr.job.recovery_timeout = 1))
  now <- as.POSIXct("2026-08-30 12:00:00", tz = "UTC")
  item <- job_test_item()
  match <- list(
    id = operation_test_id, jobType = "Execute", workspaceId = item[["workspaceId"]],
    itemId = item[["id"]], rootActivityId = job_test_id, startTimeUtc = "2026-08-30T12:00:00Z"
  )
  local_mocked_bindings(
    .fabric_job_request = function(...) list(
      status_code = 202L, location = "/jobs/instances?jobType=Execute", activity_id = job_test_id
    ),
    .httr2_collection = function(..., deadline = NULL) {
      if (is.null(deadline)) list() else list(row)
    }
  )
  run <- function() fabric_job_run(
    item, parameters = list(label = "test"), token = "offline",
    .now = function() now, .sleep = function(seconds) { now <<- now + seconds }
  )
  row <- match
  expect_identical(run()[["id"]], operation_test_id)
  for (field in c("workspaceId", "workspace_id", "itemId", "item_id", "job_type")) {
    row <- match
    row[[field]] <- operation_test_id
    expect_error(run(), class = "fabric_job_accepted_unresolved")
    schedule <- scheduler_test_response()
    schedule[[field]] <- operation_test_id
    expect_error(.fabric_job_schedule_record(schedule, job_test_handle()),
                 class = "fabric_job_schedule_protocol_error")
  }
  for (field in c("id", "jobType", "rootActivityId", "startTimeUtc")) {
    row <- match
    names(row)[names(row) == field] <- paste0(field, "Backup")
    expect_error(run(), class = "fabric_job_accepted_unresolved")
  }
})
