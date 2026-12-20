test_that("a job handle must belong to the requested workspace and item", {
  job <- job_test_handle()
  other <- job_test_item()
  other[["id"]] <- "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"
  notebook <- FabricJobItem[["new"]](other, credential = fabric_credential(token = "mock"))
  instance <- structure(list(job = job), class = "fabric_job_instance")
  calls <- 0L
  local_mocked_bindings(
    .fabric_job_request = function(...) {
      calls <<- calls + 1L
      list(status_code = 202L)
    },
    .httr2_collection = function(...) list(other)
  )

  for (handle in list(job, instance)) {
    expect_error(notebook[["cancel"]](handle), class = "fabric_job_context_error")
    expect_error(notebook[["status"]](handle), "different item")
    expect_error(notebook[["wait"]](handle, cancel_on_timeout = TRUE), "different item")
  }
  expect_error(fabric_job_cancel(job, item = other[["id"]]), "different item")
  expect_error(fabric_job_cancel(job, item = other[["displayName"]]), "different item")
  expect_error(fabric_job_cancel(job, workspace = other[["id"]]), "different workspace")
  expect_identical(calls, 0L)

  job[["item_id"]] <- toupper(other[["id"]])
  expect_true(notebook[["cancel"]](job))
  expect_identical(calls, 1L)
})

test_that("status and cancellation reject conflicting job types and instance IDs locally", {
  calls <- 0L
  local_mocked_bindings(.fabric_job_request = function(...) {
    calls <<- calls + 1L
    list(status_code = 202L)
  })
  job <- job_test_handle(item_type = "DataPipeline")
  job[["job_type"]] <- "Execute"
  instance <- structure(list(job = job, id = job[["id"]]), class = "fabric_job_instance")
  for (handle in list(job, instance)) {
    expect_error(fabric_job_status(handle, job_type = "SparkJob"), "different job type")
    expect_error(fabric_job_cancel(handle, item_type = "Notebook"), "different item type")
    expect_error(
      fabric_job_cancel(handle, item = job[["item_id"]], workspace = job[["workspace_id"]],
                        job_type = "SparkJob"),
      class = "fabric_job_context_error"
    )
  }
  instance[["id"]] <- job[["item_id"]]
  expect_error(fabric_job_cancel(instance), class = "fabric_job_context_error")
  expect_identical(calls, 0L)
  expect_true(fabric_job_cancel(job, item_type = "Data Pipeline", job_type = "execute"))
  expect_true(fabric_job_cancel(job_test_handle(), job_type = "Execute"))
  expect_identical(calls, 2L)
})

test_that("job status and history reject responses for a different run or item", {
  job <- job_test_handle()
  body <- list(id = job[["id"]], itemId = job[["item_id"]], jobType = "RunNotebook", status = "Completed")
  local_mocked_bindings(
    .fabric_job_request = function(...) list(status_code = 200L, body = body),
    .httr2_collection = function(...) list(body)
  )
  body[["id"]] <- job[["item_id"]]
  expect_error(fabric_job_status(job), class = "fabric_job_protocol_error")
  body[["id"]] <- job[["id"]]
  body[["itemId"]] <- job[["id"]]
  clock <- operation_test_clock()
  expect_error(
    fabric_job_wait(job, .now = clock[["now"]], .sleep = clock[["sleep"]]),
    class = "fabric_job_protocol_error"
  )
  expect_error(fabric_job_instances(job_test_item(), token = "test"), "different item")
  body[["itemId"]] <- job[["item_id"]]
  body[["jobType"]] <- "SparkJob"
  expect_error(fabric_job_status(job), "different job type")
  body[["jobType"]] <- "Execute"
  expect_identical(fabric_job_status(job)[["id"]], job[["id"]])
})

test_that("a pipeline ID accepts either run type and retains it on the handle", {
  item <- job_test_item("DataPipeline")
  body <- list(id = job_test_id, itemId = item[["id"]], jobType = "Pipeline", status = "Completed")
  local_mocked_bindings(
    .fabric_job_request = function(...) list(status_code = 200L, body = body)
  )
  lookup <- function(...) fabric_job_status(job_test_id, item = item, token = "test", ...)
  core <- lookup()
  expect_identical(core[["job"]][["job_type"]], "Pipeline")
  expect_identical(core[["job"]][["route"]], "core")
  expect_identical(fabric_job_status(core)[["status"]], "Completed")
  expect_error(lookup(job_type = "Execute"), class = "fabric_job_protocol_error")
  body[["jobType"]] <- "Execute"
  expect_identical(lookup()[["job"]][["job_type"]], "Execute")
  expect_error(fabric_job_status(core), "different job type")
  expect_error(lookup(job_type = "Pipeline"), "different job type")
  body[["jobType"]] <- "SparkJob"
  expect_error(lookup(), "different job type")
  body[["jobType"]] <- "Pipeline"
  body[["id"]] <- item[["id"]]
  expect_error(lookup(), "different job instance")
})

test_that("job submission checks the workspace and type of a named item", {
  item <- job_test_item()
  requests <- 0L
  local_mocked_bindings(
    .httr2_collection = function(...) list(found),
    .fabric_job_request = function(...) {
      requests <<- requests + 1L
      stop("unexpected submission")
    }
  )
  submit <- function(value) fabric_job_run(
    value, workspace = item[["workspaceId"]], item_type = "Notebook", token = "test"
  )
  found <- item
  found[["workspaceId"]] <- job_test_id
  expect_error(submit(item[["displayName"]]), "different workspace", class = "fabric_job_protocol_error")
  found <- job_test_item("DataPipeline")
  expect_error(submit(item[["displayName"]]), "different item type", class = "fabric_job_protocol_error")
  expect_error(submit(found), "different item type", class = "fabric_job_context_error")
  found <- item
  names(found)[names(found) == "id"] <- "idAlias"
  expect_error(submit(item[["displayName"]]), "item ID", class = "fabric_job_protocol_error")
  found <- c(item, list(id = job_test_id))
  expect_error(submit(item[["displayName"]]), class = "fabric_job_protocol_error")
  found <- c(item, list(type = "DataPipeline"))
  expect_error(submit(item[["displayName"]]), class = "fabric_job_protocol_error")
  found <- item
  names(found)[names(found) == "type"] <- "typeAlias"
  expect_error(
    fabric_job_run(item[["displayName"]], workspace = item[["workspaceId"]], token = "test"),
    "job_type"
  )
  expect_identical(requests, 0L)
})

test_that("job submission rejects a contradictory explicit workspace", {
  expect_error(
    fabric_job_run(
      job_test_item(),
      workspace = "99999999-9999-9999-9999-999999999999",
      token = "test-token",
      api_base = "https://api.fabric.test/v1"
    ),
    "belongs to a different workspace",
    fixed = TRUE
  )
})

test_that("job submission uses workspace-specific API endpoints", {
  call <- NULL
  local_mocked_bindings(
    .fabric_job_request = function(method, url, ...) {
      call <<- list(method = method, url = url)
      list(
        status_code = 202L,
        location = paste0(
          "/jobs/instances/",
          "33333333-3333-3333-3333-333333333333"
        ),
        retry_after = NULL
      )
    }
  )
  workspace <- structure(
    list(
      id = "22222222-2222-2222-2222-222222222222",
      displayName = "Private workspace",
      apiEndpoint = "https://workspace.z13.api.fabric.microsoft.com"
    ),
    class = c("fabric_workspace", "list")
  )

  job <- fabric_job_run(
    job_test_item(),
    workspace = workspace,
    token = "test-token"
  )

  expect_match(
    call[["url"]],
    "https://workspace.z13.api.fabric.microsoft.com/v1/workspaces/",
    fixed = TRUE
  )
  expect_equal(
    job[["api_base"]],
    "https://workspace.z13.api.fabric.microsoft.com/v1"
  )

  fabric_job_run(
    job_test_item(),
    workspace = workspace,
    token = "test-token",
    api_base = "https://explicit.test/v1"
  )
  expect_match(call[["url"]], "https://explicit.test/v1/workspaces/", fixed = TRUE)
})

test_that("job item-name lookup uses the workspace-specific endpoint", {
  lookup_url <- NULL
  run_url <- NULL
  workspace <- structure(
    list(
      id = "22222222-2222-2222-2222-222222222222",
      displayName = "Private workspace",
      apiEndpoint = "https://workspace.z13.api.fabric.microsoft.com"
    ),
    class = c("fabric_workspace", "list")
  )
  local_mocked_bindings(
    .httr2_collection = function(url, ...) {
      lookup_url <<- url
      list(list(
        id = "11111111-1111-1111-1111-111111111111",
        displayName = "Named pipeline",
        type = "DataPipeline"
      ))
    },
    .fabric_job_request = function(method, url, ...) {
      run_url <<- url
      list(
        status_code = 202L,
        location = paste0(
          "/jobs/instances/",
          "33333333-3333-3333-3333-333333333333"
        ),
        retry_after = NULL
      )
    }
  )

  fabric_job_run(
    "Named pipeline",
    workspace = workspace,
    token = "test-token"
  )

  expect_match(
    lookup_url,
    "https://workspace.z13.api.fabric.microsoft.com/v1/workspaces/",
    fixed = TRUE
  )
  expect_match(
    run_url,
    paste0(
      "https://workspace.z13.api.fabric.microsoft.com/v1/workspaces/",
      "22222222-2222-2222-2222-222222222222/dataPipelines/",
      "11111111-1111-1111-1111-111111111111/jobs/execute/instances"
    ),
    fixed = TRUE
  )
})

test_that("notebook run uses the released workload-specific route", {
  call <- NULL
  local_mocked_bindings(
    .fabric_job_request = function(
      method,
      url,
      credential,
      payload = NULL,
      idempotent = NULL,
      ...
    ) {
      call <<- list(
        method = method,
        url = url,
        credential = credential,
        payload = payload,
        idempotent = idempotent
      )
      list(
        status_code = 202L,
        location = paste0(
          "https://api.fabric.test/v1/workspaces/w/items/i/",
          "jobs/instances/33333333-3333-3333-3333-333333333333"
        ),
        retry_after = 7
      )
    },
    .httr2_collection = function(...) list()
  )

  job <- fabric_job_run(
    job_test_item(),
    parameters = list(
      count = 2L,
      ratio = 1.5,
      enabled = TRUE,
      label = "unit",
      when = as.Date("2026-07-24"),
      correlation = "44444444-4444-4444-4444-444444444444"
    ),
    parameter_types = c(correlation = "Guid"),
    default_lakehouse = list(
      id = "55555555-5555-5555-5555-555555555555",
      workspaceId = "66666666-6666-6666-6666-666666666666"
    ),
    session_tag = "fabricqueryr_tests",
    token = "test-token",
    api_base = "https://api.fabric.test/v1/"
  )

  expect_s3_class(job, "fabric_job")
  expect_equal(job[["id"]], "33333333-3333-3333-3333-333333333333")
  expect_equal(job[["retry_after"]], 7)
  expect_equal(job[["route"]], "notebook")
  expect_equal(call[["method"]], "POST")
  expect_false(call[["idempotent"]])
  expect_match(
    call[["url"]],
    paste0(
      "/notebooks/11111111-1111-1111-1111-111111111111/",
      "jobs/execute/instances?beta=false"
    ),
    fixed = TRUE
  )
  expect_false(grepl("/items/", call[["url"]], fixed = TRUE))
  expect_equal(call[["payload"]][["executionData"]][["compute"]], "Spark")
  expect_equal(
    call[["payload"]][["executionData"]][["computeConfiguration"]][["defaultLakehouse"]],
    list(
      referenceType = "ById",
      itemId = "55555555-5555-5555-5555-555555555555",
      workspaceId = "66666666-6666-6666-6666-666666666666"
    )
  )
  expect_equal(
    call[["payload"]][["executionData"]][["computeConfiguration"]][["highConcurrencyModeOptions"]],
    list(enabled = TRUE, sessionTag = "fabricqueryr_tests")
  )
  expect_equal(
    unname(vapply(
      call[["payload"]][["parameters"]],
      `[[`,
      character(1),
      "type"
    )),
    c("Integer", "Number", "Boolean", "Text", "DateTime", "Guid")
  )
  expect_null(names(call[["payload"]][["parameters"]]))
  expect_equal(call[["payload"]][["parameters"]][[5L]][["value"]], "2026-07-24T00:00:00Z")
})

test_that("job parameters serialize exactly representable integer64 values", {
  values <- c(
    "-9223372036854774784",
    "-9007199254740992",
    "0",
    "9007199254740992",
    "9007199254740994",
    "1152921504606846976",
    "9223372036854774784"
  )
  outgoing <- NULL
  local_mocked_bindings(
    .httr2_collection = function(...) list(),
    .httr2_perform = function(req, ...) {
      outgoing <<- rawToChar(req[["body"]][["data"]])
      httr2::response(
        202L,
        headers = list(
          location = "/jobs/instances/33333333-3333-3333-3333-333333333333"
        )
      )
    }
  )
  for (item in list(job_test_item(), job_test_item("Other"))) {
    for (value in values) {
      for (type in list(NULL, "Number", "Automatic", "Text")) {
        parameters <- list(
          value = if (identical(type, "Text")) {
            value
          } else {
            bit64::as.integer64(value)
          }
        )
        types <- if (is.null(type)) NULL else c(value = type)
        fabric_job_run(
          item,
          job_type = if (identical(item[["type"]], "Other")) "DefaultJob" else NULL,
          parameters = parameters,
          parameter_types = types,
          token = "test-token",
          api_base = "https://api.fabric.test/v1"
        )
        decoded <- jsonlite::fromJSON(
          outgoing,
          simplifyVector = FALSE,
          bigint_as_char = TRUE
        )[["parameters"]][[1L]]
        expect_identical(
          if (is.character(decoded[["value"]])) {
            decoded[["value"]]
          } else {
            sprintf("%.0f", decoded[["value"]])
          },
          value
        )
        expect_identical(decoded[["type"]], type %||% "Number")
        if (identical(type, "Text")) {
          expect_match(outgoing, paste0('"value":"', value, '"'), fixed = TRUE)
        } else {
          expect_identical(
            as.numeric(decoded[["value"]]),
            suppressWarnings(as.double(bit64::as.integer64(value)))
          )
        }
      }
      record <- .fabric_job_parameters(list(list(
        name = "value",
        value = bit64::as.integer64(value),
        type = "Number"
      )))[[1L]]
      expect_identical(sprintf("%.0f", record[["value"]]), value)
    }
  }
})

test_that("discovered Lakehouse workspaces cannot be overridden", {
  job_workspace <- "22222222-2222-4222-8222-222222222222"
  lakehouse_workspace <- "66666666-6666-4666-8666-666666666666"
  other_workspace <- "77777777-7777-4777-8777-777777777777"
  lakehouse <- list(
    id = "55555555-5555-4555-8555-555555555555",
    workspaceId = lakehouse_workspace,
    type = "Lakehouse"
  )
  workspace <- list(id = lakehouse_workspace, type = "Workspace")
  execution_data <- function(default_lakehouse, default_workspace = NULL) {
    .fabric_job_execution_data(
      target = list(workspace_id = job_workspace),
      route = list(route = "notebook"),
      execution_data = NULL,
      default_lakehouse = default_lakehouse,
      default_lakehouse_workspace = default_workspace,
      compute = NULL,
      session_tag = NULL
    )
  }

  inferred <- execution_data(lakehouse)
  matching_guid <- execution_data(lakehouse, toupper(lakehouse_workspace))
  matching_object <- execution_data(lakehouse, workspace)
  expect_identical(
    inferred[["computeConfiguration"]][["defaultLakehouse"]][["workspaceId"]],
    lakehouse_workspace
  )
  expect_identical(
    matching_guid[["computeConfiguration"]][["defaultLakehouse"]][["workspaceId"]],
    lakehouse_workspace
  )
  expect_identical(
    matching_object[["computeConfiguration"]][["defaultLakehouse"]][["workspaceId"]],
    lakehouse_workspace
  )

  raw_id <- execution_data(lakehouse[["id"]], workspace)
  expect_identical(
    raw_id[["computeConfiguration"]][["defaultLakehouse"]][["workspaceId"]],
    lakehouse_workspace
  )
  for (conflict in list(
    other_workspace,
    list(id = other_workspace, type = "Workspace")
  )) {
    expect_error(
      execution_data(lakehouse, conflict),
      "conflicts with the workspace recorded on `default_lakehouse`",
      fixed = TRUE
    )
  }
})

test_that("numeric job parameters reject negative zero before submission", {
  outgoing <- NULL
  local_mocked_bindings(
    .httr2_collection = function(...) list(),
    .httr2_perform = function(req, ...) {
      outgoing <<- rawToChar(req[["body"]][["data"]])
      httr2::response(
        202L,
        headers = list(
          location = "/jobs/instances/33333333-3333-3333-3333-333333333333"
        )
      )
    }
  )

  for (type in list(NULL, "Number", "Automatic")) {
    error <- rlang::catch_cnd(fabric_job_run(
      job_test_item(),
      parameters = list(negative_zero = -0),
      parameter_types = if (is.null(type)) NULL else c(negative_zero = type),
      token = "test-token",
      api_base = "https://api.fabric.test/v1"
    ))
    expect_s3_class(error, "fabric_job_parameter_precision_error")
    expect_match(error[["message"]], "cannot retain the sign", fixed = TRUE)
    expect_null(outgoing)
  }

  fabric_job_run(
    job_test_item(),
    parameters = list(negative_zero = "-0.0"),
    parameter_types = c(negative_zero = "Text"),
    token = "test-token",
    api_base = "https://api.fabric.test/v1"
  )

  expect_match(outgoing, '"value":"-0.0"', fixed = TRUE)
  expect_match(outgoing, '"type":"Text"', fixed = TRUE)
})

test_that("jobs reject repeated parameter fields and infinite dates before submission", {
  local_mocked_bindings(
    .httr2_collection = function(...) stop("must not query history"),
    .httr2_perform = function(...) stop("must not submit")
  )
  run <- function(parameters, types = NULL) {
    fabric_job_run(
      job_test_item(), parameters = parameters, parameter_types = types,
      token = "test-token", api_base = "https://api.fabric.test/v1"
    )
  }
  record <- list(name = "count", value = 1, type = "Number")
  for (field in names(record)) {
    duplicate <- c(record, record[field])
    expect_error(run(list(duplicate)), "exactly once", class = "fabric_job_validation_error")
  }
  for (day in c(-Inf, Inf)) {
    params <- list(run_date = as.Date(day, origin = "1970-01-01"))
    for (types in list(NULL, c(run_date = "DateTime"), c(run_date = "Automatic"))) {
      expect_error(run(params, types), "must be finite", class = "fabric_job_validation_error")
    }
  }
})

test_that("Automatic job parameters reject non-finite numbers locally", {
  local_mocked_bindings(
    .httr2_collection = function(...) stop("must not query history"),
    .httr2_perform = function(...) stop("must not submit")
  )

  for (value in list(NaN, Inf, -Inf)) {
    for (type in list(NULL, "Number", "Automatic")) {
      error <- rlang::catch_cnd(fabric_job_run(
        job_test_item(),
        parameters = list(value = value),
        parameter_types = if (is.null(type)) NULL else c(value = type),
        token = "test-token",
        api_base = "https://api.fabric.test/v1"
      ))
      expect_s3_class(error, "fabric_job_parameter_precision_error")
      expect_match(error[["message"]], "must be finite", fixed = TRUE)
    }
  }
})

test_that("unsafe integer64 job parameters fail before any request", {
  local_mocked_bindings(
    .httr2_collection = function(...) stop("must not query history"),
    .httr2_perform = function(...) stop("must not submit")
  )
  for (value in c(
    "-9223372036854775807",
    "-9007199254740993",
    "9007199254740993",
    "9223372036854775807"
  )) {
    for (type in list(NULL, "Number", "Automatic")) {
      error <- rlang::catch_cnd(fabric_job_run(
        job_test_item(),
        parameters = list(value = bit64::as.integer64(value)),
        parameter_types = if (is.null(type)) NULL else c(value = type),
        token = "test-token",
        api_base = "https://api.fabric.test/v1"
      ))
      expect_s3_class(error, "fabric_job_parameter_precision_error")
    }
    text <- .fabric_job_parameters(list(
      value = as.character(bit64::as.integer64(value))
    ))[[1L]]
    expect_identical(text[["value"]], value)
    expect_identical(text[["type"]], "Text")
  }
  expect_snapshot(error = TRUE, {
    .fabric_job_parameters(list(
      value = bit64::as.integer64("9007199254740993")
    ))
  })
  expect_snapshot(error = TRUE, {
    .fabric_job_parameters(list(list(
      name = "value",
      value = bit64::as.integer64("9223372036854775807"),
      type = "Number"
    )))
  })
})

test_that("finite job numbers reject decimal binder loss before transport", {
  requests <- 0L
  local_mocked_bindings(.httr2_perform = function(...) {
    requests <<- requests + 1L
    stop("must not reach transport")
  })
  adjacent <- as.numeric("0x1.79ca10c924224p-67")
  unsafe <- c(
    .Machine[["double.xmin"]] * .Machine[["double.eps"]],
    1e-29,
    as.numeric("0x1.fb0f6be50601ap-94"),
    adjacent,
    .Machine[["double.xmax"]],
    2^96
  )
  for (value in c(unsafe, -unsafe)) {
    for (type in list(NULL, "Number", "Automatic")) {
      error <- rlang::catch_cnd(fabric_job_run(
        job_test_item(),
        parameters = list(value = value),
        parameter_types = if (is.null(type)) NULL else c(value = type),
        token = "test-token",
        api_base = "https://api.fabric.test/v1"
      ))
      expect_s3_class(error, "fabric_job_parameter_precision_error")
      expect_match(error[["message"]], "decimal parameter binder", fixed = TRUE)
      expect_match(error[["message"]], "with type Text", fixed = TRUE)
    }
  }
  expect_identical(requests, 0L)
})

test_that("safe Number tokens and explicit Text survive public submission", {
  outgoing <- NULL
  local_mocked_bindings(.httr2_perform = function(req, ...) {
    if (is.null(req[["body"]])) {
      return(httr2::response(
        200L,
        headers = list(`content-type` = "application/json"),
        body = charToRaw('{"value":[]}')
      ))
    }
    outgoing <<- rawToChar(req[["body"]][["data"]])
    httr2::response(
      202L,
      headers = list(
        location = "/jobs/instances/33333333-3333-3333-3333-333333333333"
      )
    )
  })
  # Use exact binary64 input: R's decimal parser can select the next double
  # above 1e-28 on macOS ARM, which correctly fails the decimal binder check.
  safe <- c(
    0,
    0.1,
    pi,
    as.numeric("0x1.fb0f6be506019p-94"),
    1e-20,
    1 + .Machine[["double.eps"]],
    1e28
  )
  for (value in c(safe, -safe[safe != 0])) {
    for (type in list(NULL, "Number", "Automatic")) {
      fabric_job_run(
        job_test_item(),
        parameters = list(value = value),
        parameter_types = if (is.null(type)) NULL else c(value = type),
        token = "test-token",
        api_base = "https://api.fabric.test/v1"
      )
      decoded <- jsonlite::fromJSON(outgoing, simplifyVector = FALSE)
      expect_identical(decoded[["parameters"]][[1L]][["type"]], type %||% "Number")
      expect_identical(
        writeBin(as.numeric(decoded[["parameters"]][[1L]][["value"]]), raw(), size = 8L),
        writeBin(value, raw(), size = 8L)
      )
    }
  }
  for (value in c(
    .Machine[["double.xmax"]],
    .Machine[["double.xmin"]] * .Machine[["double.eps"]]
  )) {
    text <- sprintf("%.17g", value)
    fabric_job_run(
      job_test_item(),
      parameters = list(value = text),
      parameter_types = c(value = "Text"),
      token = "test-token",
      api_base = "https://api.fabric.test/v1"
    )
    decoded <- jsonlite::fromJSON(outgoing, simplifyVector = FALSE)
    expect_identical(decoded[["parameters"]][[1L]][["type"]], "Text")
    expect_identical(decoded[["parameters"]][[1L]][["value"]], text)
  }
})

test_that("job decimal binder model handles ties, carry and coefficient range", {
  cases <- c(
    "5e-29" = "0e-28",
    "15e-29" = "2e-28",
    "25e-29" = "2e-28",
    "-35e-29" = "-4e-28",
    "0.0000000000000000000000000001500" = "2e-28",
    "79228162514264337593543950335.0" = "79228162514264337593543950335e-0",
    "79228162514264337593543950335.4" = "79228162514264337593543950335e-0",
    "79228162514264337593543950334.5" = "79228162514264337593543950334e-0",
    "7922816251426433759354395033.55" = "7922816251426433759354395034e-0"
  )
  for (token in names(cases)) {
    expect_identical(.fabric_job_decimal_token(token), unname(cases[[token]]))
  }
  expect_null(.fabric_job_decimal_token("79228162514264337593543950335.5"))
  expect_null(.fabric_job_decimal_token("-79228162514264337593543950336"))
  expect_null(.fabric_job_decimal_token("[1.5]"))
  expect_identical(
    .fabric_job_decimal_token("0.99999999999999999999999999995"),
    paste0("1", strrep("0", 28L), "e-28")
  )
})

test_that("integer64 job parameters retain scalar and explicit integer validation", {
  lower <- .fabric_job_parameter(
    "value",
    bit64::as.integer64("-2147483648"),
    "Integer"
  )
  upper <- .fabric_job_parameter(
    "value",
    bit64::as.integer64("2147483647"),
    "Integer"
  )
  expect_identical(lower[["value"]], -2147483648)
  expect_identical(upper[["value"]], 2147483647L)
  expect_snapshot(error = TRUE, {
    .fabric_job_parameter("value", bit64::as.integer64("2147483648"), "Integer")
  })
  expect_snapshot(error = TRUE, {
    .fabric_job_parameters(list(value = bit64::as.integer64(NA)))
  })
  expect_snapshot(error = TRUE, {
    .fabric_job_parameters(list(value = bit64::as.integer64(c("1", "2"))))
  })
  for (value in c(
    pi,
    1 + .Machine[["double.eps"]],
    1e28,
    as.numeric("0x1.fb0f6be506019p-94")
  )) {
    expect_identical(
      .fabric_job_parameter("value", value, "Number")[["value"]],
      value
    )
  }
})

test_that("notebook run preserves configured compute without overrides", {
  payload <- "not called"
  local_mocked_bindings(
    .fabric_job_request = function(
      method,
      url,
      credential,
      payload = NULL,
      ...
    ) {
      payload <<- payload
      list(
        status_code = 202L,
        location = paste0(
          "/jobs/instances/",
          "33333333-3333-3333-3333-333333333333"
        ),
        retry_after = NULL
      )
    }
  )

  fabric_job_run(
    job_test_item(),
    token = "test-token",
    api_base = "https://api.fabric.test/v1"
  )

  expect_null(payload)
})

test_that("data pipeline run uses current typed path without a JSON payload", {
  call <- NULL
  local_mocked_bindings(
    .fabric_job_request = function(
      method,
      url,
      credential,
      payload = NULL,
      idempotent = NULL,
      ...
    ) {
      call <<- list(
        method = method,
        url = url,
        payload = payload,
        idempotent = idempotent
      )
      list(
        status_code = 202L,
        location = paste0(
          "/jobs/instances/",
          "33333333-3333-3333-3333-333333333333"
        ),
        retry_after = NULL
      )
    }
  )

  job <- fabric_job_run(
    job_test_item("DataPipeline"),
    token = "test-token",
    api_base = "https://api.fabric.test/v1"
  )

  expect_equal(job[["job_type"]], "Execute")
  expect_equal(job[["route"]], "data_pipeline")
  expect_match(
    call[["url"]],
    paste0(
      "/dataPipelines/11111111-1111-1111-1111-111111111111/",
      "jobs/execute/instances"
    ),
    fixed = TRUE
  )
  expect_null(call[["payload"]])
  expect_false(call[["idempotent"]])
})

test_that("data pipeline run retains explicit legacy core contract", {
  call <- NULL
  local_mocked_bindings(
    .fabric_job_request = function(
      method,
      url,
      credential,
      payload = NULL,
      ...
    ) {
      call <<- list(method = method, url = url, payload = payload)
      list(
        status_code = 202L,
        location = paste0(
          "/jobs/instances/",
          "33333333-3333-3333-3333-333333333333"
        ),
        retry_after = NULL
      )
    }
  )

  job <- fabric_job_run(
    job_test_item("DataPipeline"),
    job_type = "Pipeline",
    token = "test-token",
    api_base = "https://api.fabric.test/v1"
  )

  expect_equal(job[["job_type"]], "Pipeline")
  expect_equal(job[["route"]], "core")
  expect_match(
    call[["url"]],
    "/items/11111111-1111-1111-1111-111111111111/jobs/Pipeline/instances",
    fixed = TRUE
  )
  expect_null(call[["payload"]])
})

test_that("job types reject URI dot segments", {
  for (job_type in c(".", "..")) {
    expect_error(
      .fabric_job_route("CustomItem", job_type),
      "safe path segment",
      fixed = TRUE
    )
  }
  expect_equal(
    .fabric_job_route("CustomItem", "Refresh.v2")[["job_type"]],
    "Refresh.v2"
  )
})

test_that("job submission rejects missing or malformed Location headers", {
  response <- list(status_code = 202L, location = NULL, retry_after = NULL)
  local_mocked_bindings(
    .fabric_job_request = function(...) response
  )

  missing <- expect_error(
    fabric_job_run(
      job_test_item(),
      token = "test-token",
      api_base = "https://api.fabric.test/v1"
    ),
    class = "fabric_job_protocol_error"
  )
  expect_match(conditionMessage(missing), "Location header", fixed = TRUE)

  response[["location"]] <- "/jobs/instances/not-a-guid"
  malformed <- expect_error(
    fabric_job_run(
      job_test_item(),
      token = "test-token",
      api_base = "https://api.fabric.test/v1"
    ),
    class = "fabric_job_protocol_error"
  )
  expect_match(
    conditionMessage(malformed),
    "valid job instance ID",
    fixed = TRUE
  )
})

test_that("submission compares every reported instance ID ignoring GUID case", {
  id <- "aaaaaaaa-1111-4111-8111-111111111111"
  body <- list(id = toupper(id), jobInstanceId = id, job_instance_id = id)
  local_mocked_bindings(.fabric_job_request = function(...) {
    list(location = paste0("/jobs/instances/", id), body = body, status_code = 202L)
  })
  submit <- function() fabric_job_run(job_test_item(), token = "test")
  expect_identical(submit()[["id"]], id)
  body[["jobInstanceId"]] <- job_test_id
  expect_error(submit(), "conflicting", class = "fabric_job_accepted_unresolved")
  body[["jobInstanceId"]] <- NULL
  body[["job_instance_id"]] <- c(id, job_test_id)
  expect_error(submit(), "invalid", class = "fabric_job_accepted_unresolved")
})

test_that("a matching activity cannot revive an earlier job", {
  now <- as.POSIXct("2026-08-30 12:00:00", tz = "UTC")
  prior <- list(
    id = "aaaaaaaa-1111-4111-8111-111111111111", jobType = "Execute",
    rootActivityId = job_test_id, startTimeUtc = "2026-08-30T11:59:30Z"
  )
  withr::local_options(fabricqueryr.job.recovery_timeout = 2)
  local_mocked_bindings(
    .fabric_job_request = function(...) list(
      status_code = 202L, location = "/jobs/instances?jobType=Execute",
      activity_id = job_test_id
    ),
    .httr2_collection = function(..., deadline = NULL) {
      if (!is.null(deadline)) prior[["id"]] <- toupper(prior[["id"]])
      list(prior)
    }
  )
  error <- rlang::catch_cnd(fabric_job_run(
    job_test_item(), parameters = list(label = "unit"), token = "test",
    .now = function() now, .sleep = function(seconds) { now <<- now + seconds }
  ))
  expect_s3_class(error, "fabric_job_accepted_unresolved")
  expect_length(error[["matching_ids"]], 0L)
})

test_that("parameterized jobs recover collection Location instance IDs", {
  history_url <- NULL
  history_calls <- 0L
  waits <- numeric()
  now <- as.POSIXct("2026-08-30 12:00:00", tz = "UTC")
  local_mocked_bindings(
    .fabric_job_request = function(...) {
      now <<- now + 20
      list(
        status_code = 202L,
        location = paste0(
          "https://api.fabric.test/v1/workspaces/workspace/items/item/",
          "jobs/instances?jobType=RunNotebook"
        ),
        retry_after = 5,
        request_id = "55555555-5555-5555-5555-555555555555",
        body = list()
      )
    },
    .httr2_collection = function(url, credential, audience, ...) {
      history_calls <<- history_calls + 1L
      history_url <<- url
      expect_s3_class(credential, "fabric_credential")
      expect_identical(audience, .fabric_audience[["fabric"]])
      if (history_calls == 1L) {
        return(list(list(
          id = "44444444-4444-4444-4444-444444444444",
          itemId = "11111111-1111-1111-1111-111111111111",
          jobType = "RunNotebook",
          invokeType = "Manual",
          startTimeUtc = "2026-08-30T11:58:00Z"
        )))
      }
      records <- list(list(
        id = "44444444-4444-4444-4444-444444444444",
        itemId = "11111111-1111-1111-1111-111111111111",
        jobType = "RunNotebook",
        invokeType = "Manual",
        startTimeUtc = "2026-08-30T11:58:00Z"
      ))
      if (history_calls >= 3L) {
        records[[2L]] <- list(
          rootActivityId = "55555555-5555-5555-5555-555555555555",
          id = "33333333-3333-3333-3333-333333333333",
          itemId = "11111111-1111-1111-1111-111111111111",
          jobType = "RunNotebook",
          invokeType = "Manual",
          startTimeUtc = "2026-08-30T12:00:00Z"
        )
      }
      records
    }
  )

  job <- fabric_job_run(
    job_test_item(),
    parameters = list(label = "unit"),
    token = "test-token",
    api_base = "https://api.fabric.test/v1",
    .sleep = function(seconds) {
      waits <<- c(waits, seconds)
      now <<- now + seconds
    },
    .now = function() now
  )

  expect_identical(job[["id"]], "33333333-3333-3333-3333-333333333333")
  expect_identical(history_calls, 3L)
  expect_equal(waits, c(5, 1))
  expect_match(
    history_url,
    paste0(
      "/workspaces/22222222-2222-2222-2222-222222222222/",
      "items/11111111-1111-1111-1111-111111111111/jobs/instances"
    ),
    fixed = TRUE
  )
})

test_that("notebook recovery recognizes Execute without accepting unrelated jobs", {
  item <- job_test_item()
  now <- as.POSIXct("2026-08-30 12:00:00", tz = "UTC")
  submitted <- FALSE
  record <- list(
    id = job_test_id, itemId = item[["id"]], jobType = "Execute", invokeType = "Manual",
    rootActivityId = "55555555-5555-5555-5555-555555555555",
    startTimeUtc = "2026-08-30T12:00:00Z"
  )
  unrelated <- record
  unrelated[["id"]] <- "44444444-4444-4444-4444-444444444444"
  unrelated[["jobType"]] <- "SparkJob"
  local_mocked_bindings(
    .fabric_job_request = function(...) {
      submitted <<- TRUE
      list(
        status_code = 202L, location = "/jobs/instances?jobType=Execute",
        request_id = record[["rootActivityId"]], body = list()
      )
    },
    .httr2_collection = function(...) {
      if (submitted) list(unrelated, record) else list()
    }
  )
  job <- fabric_job_run(
    item, parameters = list(label = "unit"), token = "test",
    .sleep = function(seconds) {
      now <<- now + seconds
    },
    .now = function() now
  )
  expect_identical(job[["id"]], job_test_id)
})

test_that("an uncorrelated submission stops before waiting or polling", {
  history_calls <- 0L
  local_mocked_bindings(
    .fabric_job_request = function(...) list(
      status_code = 202L, location = "/jobs/instances?jobType=Execute",
      retry_after = 60, request_id = request_id
    ),
    .httr2_collection = function(...) {
      history_calls <<- history_calls + 1L
      list()
    }
  )
  for (request_id in list(NULL, "invalid")) {
    error <- rlang::catch_cnd(fabric_job_run(
      job_test_item("Dataflow"), job_type = "Execute", parameters = list(label = "unit"),
      token = "test", .sleep = function(...) fail("Unexpected wait")
    ))
    expect_s3_class(error, "fabric_job_accepted_unresolved")
    expect_true(error[["accepted"]])
    expect_match(conditionMessage(error), "correlation ID")
  }
  expect_identical(history_calls, 2L)
})

test_that("parameterized job recovery refuses ambiguous history", {
  now <- as.POSIXct("2026-08-30 12:00:00", tz = "UTC")
  history_calls <- 0L
  local_mocked_bindings(
    .fabric_job_request = function(...) {
      list(
        status_code = 202L,
        location = "/jobs/instances?jobType=RunNotebook",
        request_id = "55555555-5555-5555-5555-555555555555",
        retry_after = NULL,
        body = list()
      )
    },
    .httr2_collection = function(...) {
      history_calls <<- history_calls + 1L
      if (history_calls == 1L) {
        return(list())
      }
      started <- "2026-08-30T12:00:00Z"
      list(
        list(
          id = "33333333-3333-3333-3333-333333333333",
          jobType = "RunNotebook",
          invokeType = "Manual",
          startTimeUtc = started
        ),
        list(
          id = "44444444-4444-4444-4444-444444444444",
          jobType = "Execute",
          invokeType = "Manual",
          startTimeUtc = started
        )
      )
    }
  )

  error <- rlang::catch_cnd(fabric_job_run(
    job_test_item(),
    parameters = list(label = "unit"),
    token = "test-token",
    api_base = "https://api.fabric.test/v1",
    .sleep = function(seconds) {
      now <<- now + seconds
    },
    .now = function() now
  ))

  expect_s3_class(error, "fabric_job_accepted_unresolved")
  expect_s3_class(error, "fabric_job_protocol_error")
  expect_identical(error[["accepted"]], TRUE)
  expect_length(error[["matching_ids"]], 2L)
  expect_match(conditionMessage(error), "do not resubmit", fixed = TRUE)
})

test_that("parameterized job recovery detects staggered concurrent runs", {
  now <- as.POSIXct("2026-08-30 12:00:00", tz = "UTC")
  history_calls <- 0L
  local_mocked_bindings(
    .fabric_job_request = function(...) {
      list(
        status_code = 202L,
        location = "/jobs/instances?jobType=RunNotebook",
        request_id = "55555555-5555-5555-5555-555555555555",
        retry_after = NULL,
        body = list()
      )
    },
    .httr2_collection = function(...) {
      history_calls <<- history_calls + 1L
      if (history_calls == 1L) {
        return(list())
      }
      ids <- if (history_calls <= 3L) {
        "33333333-3333-3333-3333-333333333333"
      } else {
        c(
          "33333333-3333-3333-3333-333333333333",
          "44444444-4444-4444-4444-444444444444"
        )
      }
      lapply(ids, function(id) {
        list(
          id = id,
          jobType = "RunNotebook",
          invokeType = "Manual",
          startTimeUtc = "2026-08-30T12:00:00Z"
        )
      })
    }
  )

  error <- rlang::catch_cnd(fabric_job_run(
    job_test_item(),
    parameters = list(label = "unit"),
    token = "test-token",
    api_base = "https://api.fabric.test/v1",
    .sleep = function(seconds) {
      now <<- now + seconds
    },
    .now = function() now
  ))

  expect_s3_class(error, "fabric_job_accepted_unresolved")
  expect_length(error[["matching_ids"]], 2L)
  expect_identical(history_calls, 4L)
  expect_null(error[["id"]])
  requests <- 0L
  local_mocked_bindings(.fabric_job_request = function(...) {
    requests <<- requests + 1L
    stop("unexpected request for unresolved job")
  })
  expect_s3_class(rlang::catch_cnd(fabric_job_cancel(error)), "error")
  expect_s3_class(rlang::catch_cnd(fabric_job_wait(error)), "error")
  expect_identical(requests, 0L)
})

test_that("parameterized job recovery times out as accepted and unresolved", {
  now <- as.POSIXct("2026-08-30 12:00:00", tz = "UTC")
  history_calls <- 0L
  withr::local_options(
    fabricqueryr.job.recovery_timeout = 2,
    fabricqueryr.job.recovery_poll_interval = 1
  )
  local_mocked_bindings(
    .fabric_job_request = function(...) {
      list(
        status_code = 202L,
        location = "/jobs/instances?jobType=RunNotebook",
        request_id = "55555555-5555-5555-5555-555555555555",
        retry_after = 0,
        body = list()
      )
    },
    .httr2_collection = function(...) {
      history_calls <<- history_calls + 1L
      list()
    }
  )

  error <- rlang::catch_cnd(fabric_job_run(
    job_test_item(),
    parameters = list(label = "unit"),
    token = "test-token",
    api_base = "https://api.fabric.test/v1",
    .sleep = function(seconds) {
      now <<- now + seconds
    },
    .now = function() now
  ))

  expect_s3_class(error, "fabric_job_accepted_unresolved")
  expect_identical(error[["accepted"]], TRUE)
  expect_identical(history_calls, 4L)
  expect_match(conditionMessage(error), "recovery deadline", fixed = TRUE)
})

test_that("job POST requests carry an explicit zero-length body", {
  request <- NULL
  local_mocked_bindings(
    .httr2_perform = function(req, ...) {
      request <<- req
      httr2::response(status_code = 202L)
    }
  )

  .fabric_job_request(
    "POST",
    "https://api.fabric.test/v1/jobs",
    fabric_credential(token = "test-token"),
    payload = NULL,
    parse_json = FALSE
  )

  expect_identical(request[["body"]][["type"]], "raw")
  expect_length(request[["body"]][["data"]], 0L)
})

test_that("empty job object fields serialize as objects", {
  request <- NULL
  local_mocked_bindings(
    .httr2_perform = function(req, ...) {
      request <<- req
      httr2::response(status_code = 202L)
    }
  )
  empty_execution <- .fabric_job_execution_data(
    target = list(workspace_id = "22222222-2222-4222-8222-222222222222"),
    route = list(route = "core"),
    execution_data = list(),
    default_lakehouse = NULL,
    default_lakehouse_workspace = NULL,
    compute = NULL,
    session_tag = NULL
  )
  notebook_execution <- .fabric_job_execution_data(
    target = list(workspace_id = "22222222-2222-4222-8222-222222222222"),
    route = list(route = "notebook"),
    execution_data = list(compute = "Spark", computeConfiguration = list()),
    default_lakehouse = NULL,
    default_lakehouse_workspace = NULL,
    compute = NULL,
    session_tag = NULL
  )

  .fabric_job_request(
    "POST",
    "https://api.fabric.test/v1/jobs",
    fabric_credential(token = "test-token"),
    payload = list(
      executionData = empty_execution,
      notebookExecutionData = notebook_execution
    ),
    parse_json = FALSE
  )

  body <- rawToChar(request[["body"]][["data"]])
  expect_match(body, '"executionData":{}', fixed = TRUE)
  expect_match(body, '"computeConfiguration":{}', fixed = TRUE)
  expect_false(grepl('"executionData":[]', body, fixed = TRUE))
  expect_false(grepl('"computeConfiguration":[]', body, fixed = TRUE))
})

test_that("job submissions accept successful responses without bodies", {
  submitted_at <- as.POSIXct("2026-09-05 12:00:00", tz = "UTC")
  now <- submitted_at
  local_mocked_bindings(
    .httr2_perform = function(req, ...) {
      now <<- now + 20
      httr2::response(
        status_code = 202L,
        headers = list(
          Location = paste0(
            "https://api.fabric.test/v1/jobs/instances/",
            "33333333-3333-3333-3333-333333333333"
          ),
          `Retry-After` = "60"
        )
      )
    }
  )

  job <- fabric_job_run(
    job_test_item(),
    token = "test-token",
    api_base = "https://api.fabric.test/v1",
    .now = function() now
  )

  expect_s3_class(job, "fabric_job")
  expect_identical(job[["id"]], "33333333-3333-3333-3333-333333333333")
  expect_identical(job[["retry_after"]], 60)
  expect_identical(job[["submitted_at"]], submitted_at)
  expect_identical(job[["next_poll_at"]], now + 60)
})

test_that("job POST requests preserve one-element schema arrays", {
  request <- NULL
  local_mocked_bindings(
    .httr2_perform = function(req, ...) {
      request <<- req
      httr2::response(status_code = 202L)
    }
  )

  .fabric_job_request(
    "POST",
    "https://api.fabric.test/v1/jobs",
    fabric_credential(token = "test-token"),
    payload = list(
      executionData = list(
        additionalLibraryUris = "abfss://account/library.zip",
        computeConfiguration = list(
          jars = "abfss://account/library.jar",
          sparkProperties = list(
            primary = list(key = "spark.test", value = "enabled")
          ),
          mountPoints = list(
            input = list(
              source = "abfss://account/input",
              mountPointPath = "/mnt/input"
            ),
            output = list(
              source = "abfss://account/output",
              mountPointPath = "/mnt/output"
            )
          )
        ),
        customExtension = list(
          values = I("only"),
          files = list(input = "data.csv"),
          parameters = list(marker = "keep")
        )
      ),
      parameters = list(list(name = "mode", type = "Text", value = "test"))
    ),
    parse_json = FALSE
  )

  body <- rawToChar(request[["body"]][["data"]])
  parsed <- jsonlite::fromJSON(body, simplifyVector = FALSE)
  expect_length(parsed[["executionData"]][["additionalLibraryUris"]], 1L)
  expect_length(parsed[["executionData"]][["computeConfiguration"]][["jars"]], 1L)
  expect_length(parsed[["executionData"]][["computeConfiguration"]][["sparkProperties"]], 1L)
  expect_length(parsed[["executionData"]][["computeConfiguration"]][["mountPoints"]], 2L)
  expect_length(parsed[["executionData"]][["customExtension"]][["values"]], 1L)
  expect_identical(
    parsed[["executionData"]][["customExtension"]][["files"]],
    list(input = "data.csv")
  )
  expect_identical(
    parsed[["executionData"]][["customExtension"]][["parameters"]],
    list(marker = "keep")
  )
  expect_length(parsed[["parameters"]], 1L)
  expect_match(
    body,
    '"additionalLibraryUris":\\["abfss://account/library.zip"\\]'
  )
  expect_match(body, '"jars":\\["abfss://account/library.jar"\\]')
  expect_match(body, '"sparkProperties":\\[')
  expect_match(body, '"mountPoints":\\[')
  expect_match(body, '"values":\\["only"\\]')
})

test_that("Spark job definition execution data uses its typed route", {
  call <- NULL
  local_mocked_bindings(
    .fabric_job_request = function(
      method,
      url,
      credential,
      payload = NULL,
      ...
    ) {
      call <<- list(method = method, url = url, payload = payload)
      list(
        status_code = 202L,
        location = paste0(
          "/jobs/instances/",
          "33333333-3333-3333-3333-333333333333"
        ),
        retry_after = 1
      )
    }
  )
  reference <- list(
    referenceType = "ById",
    itemId = "55555555-5555-5555-5555-555555555555",
    workspaceId = "22222222-2222-2222-2222-222222222222"
  )

  job <- fabric_job_run(
    job_test_item("SparkJobDefinition"),
    execution_data = list(
      executableFile = "abfss://container@account/path/job.py",
      commandLineArguments = "--mode test",
      additionalLibraryUris = c(
        "abfss://container@account/path/library.zip"
      ),
      defaultLakehouseId = reference
    ),
    token = "test-token",
    api_base = "https://api.fabric.test/v1"
  )

  expect_equal(job[["route"]], "spark_job_definition")
  expect_match(call[["url"]], "/sparkJobDefinitions/", fixed = TRUE)
  expect_match(call[["url"]], "/jobs/sparkjob/instances", fixed = TRUE)
  expect_equal(call[["payload"]][["executionData"]][["defaultLakehouseId"]], reference)
})

test_that("typed DataPipeline jobs reject undocumented request bodies", {
  # Exercises scheduler recovery with real-time polling.
  skip_on_cran()
  call <- NULL
  local_mocked_bindings(
    .fabric_job_request = function(
      method,
      url,
      credential,
      payload = NULL,
      ...
    ) {
      call <<- list(method = method, url = url, payload = payload)
      list(
        status_code = 202L,
        location = paste0(
          "/jobs/instances/",
          "33333333-3333-3333-3333-333333333333"
        ),
        retry_after = NULL
      )
    }
  )

  expect_error(
    fabric_job_run(
      job_test_item("DataPipeline"),
      execution_data = list(executeOption = "ApplyChangesIfNeeded"),
      token = "test-token",
      api_base = "https://api.fabric.test/v1"
    ),
    "do not support `parameters` or `execution_data`",
    fixed = TRUE
  )
  expect_error(
    fabric_job_run(
      job_test_item("DataPipeline"),
      parameters = list(mode = "test"),
      token = "test-token",
      api_base = "https://api.fabric.test/v1"
    ),
    "do not support `parameters` or `execution_data`",
    fixed = TRUE
  )
  expect_null(call)

  fabric_job_run(
    job_test_item("DataPipeline"),
    job_type = "Pipeline",
    execution_data = list(executeOption = "ApplyChangesIfNeeded"),
    token = "test-token",
    api_base = "https://api.fabric.test/v1"
  )
  expect_equal(
    call[["payload"]][["executionData"]],
    list(executeOption = "ApplyChangesIfNeeded")
  )
  expect_match(call[["url"]], "/jobs/Pipeline/instances", fixed = TRUE)

  expect_error(
    fabric_job_run(
      job_test_item("SparkJobDefinition"),
      parameters = list(mode = "test"),
      token = "test-token",
      api_base = "https://api.fabric.test/v1"
    ),
    "do not support `parameters`",
    fixed = TRUE
  )
})

test_that("status normalizes documented metadata and notebook exit value", {
  called_url <- NULL
  local_mocked_bindings(
    .fabric_job_request = function(
      method,
      url,
      credential,
      idempotent = NULL,
      ...
    ) {
      called_url <<- url
      expect_equal(method, "GET")
      expect_true(idempotent)
      list(
        status_code = 200L,
        retry_after = 3,
        body = list(
          id = "33333333-3333-3333-3333-333333333333",
          itemId = "11111111-1111-1111-1111-111111111111",
          jobType = "RunNotebook",
          invokeType = "Manual",
          status = "Completed",
          rootActivityId = "77777777-7777-7777-7777-777777777777",
          startTimeUtc = "2026-07-24T10:00:00Z",
          endTimeUtc = "2026-07-24T10:01:02.500Z",
          properties = list(exitValue = "fabricqueryr-job-success:unit")
        )
      )
    }
  )

  result <- fabric_job_status(job_test_handle(), notebook_details = TRUE)

  expect_s3_class(result, "fabric_job_instance")
  expect_equal(result[["status"]], "Completed")
  expect_equal(result[["invoke_type"]], "Manual")
  expect_equal(
    result[["root_activity_id"]],
    "77777777-7777-7777-7777-777777777777"
  )
  expect_equal(result[["exit_value"]], "fabricqueryr-job-success:unit")
  expect_s3_class(result[["start_time"]], "POSIXct")
  expect_s3_class(result[["end_time"]], "POSIXct")
  expect_equal(result[["retry_after"]], 3)
  expect_true(result[["visible"]])
  expect_match(called_url, "/notebooks/", fixed = TRUE)
  expect_match(called_url, "?beta=true", fixed = TRUE)
})

test_that("job handles honor explicit tenant and client authentication", {
  captured_credential <- NULL
  local_mocked_bindings(
    .fabric_job_request = function(
      method,
      url,
      credential,
      ...
    ) {
      captured_credential <<- credential
      list(
        status_code = 200L,
        retry_after = NULL,
        body = list(
          id = "33333333-3333-3333-3333-333333333333",
          status = "Completed"
        )
      )
    }
  )
  job <- job_test_handle(item_type = "DataPipeline")

  fabric_job_status(job)
  expect_identical(captured_credential, .fabric_job_credential(job))

  fabric_job_status(
    job,
    tenant_id = "other-tenant",
    client_id = "other-client"
  )
  expect_identical(captured_credential[["type"]], "AzureAuth")
  provider_environment <- environment(captured_credential[["provider"]])
  expect_identical(
    get("tenant_id", envir = provider_environment),
    "other-tenant"
  )
  expect_identical(
    get("client_id", envir = provider_environment),
    "other-client"
  )
})

test_that("job handles do not serialize their stored bearer credential", {
  secret <- "sentinel-job-bearer-secret"
  reference <- .fabric_job_credential_reference(
    fabric_credential(token = secret)
  )
  job <- job_test_handle(item_type = "DataPipeline")
  job[["credential"]] <- reference[["reference"]]
  job[[".credential_key"]] <- reference[["key"]]

  expect_identical(
    fabric_get_token(.fabric_job_credential(job), "audience"),
    secret
  )
  serialized <- serialize(job, NULL, ascii = TRUE)
  expect_false(grepl(secret, rawToChar(serialized), fixed = TRUE))

  restored <- unserialize(serialized)
  expect_error(
    .fabric_job_credential(restored),
    "no longer has an in-process credential",
    class = "fabric_job_credential_error"
  )
})

test_that("job selectors cannot be combined before lookup or cancellation", {
  requested <- FALSE
  local_mocked_bindings(
    .fabric_job_request = function(...) {
      requested <<- TRUE
      stop("unexpected request")
    },
    fabric_item = function(...) {
      requested <<- TRUE
      stop("unexpected lookup")
    }
  )
  id <- "33333333-3333-3333-3333-333333333333"
  handle <- structure(list(id = id), class = "fabric_job")
  instance <- structure(list(job = handle), class = "fabric_job_instance")
  for (fun in list(fabric_job_status, fabric_job_cancel)) {
    for (job in list(id, handle, instance)) {
      for (alias in c(id, "99999999-9999-9999-9999-999999999999")) {
        expect_error(
          fun(job = job, job_instance_id = alias),
          "cannot be combined"
        )
      }
    }
  }
  expect_false(requested)
})

test_that("status reconstructs context from a raw job instance ID", {
  called_url <- NULL
  local_mocked_bindings(
    .fabric_job_request = function(method, url, ...) {
      called_url <<- url
      expect_equal(method, "GET")
      list(
        status_code = 200L,
        retry_after = NULL,
        body = list(
          id = "33333333-3333-3333-3333-333333333333",
          status = "Completed"
        )
      )
    }
  )

  result <- fabric_job_status(
    job_instance_id = "33333333-3333-3333-3333-333333333333",
    workspace = "22222222-2222-2222-2222-222222222222",
    item = "11111111-1111-1111-1111-111111111111",
    item_type = "DataPipeline",
    job_type = "Pipeline",
    token = "test-token",
    api_base = "https://api.fabric.test/v1"
  )

  expect_s3_class(result, "fabric_job_instance")
  expect_equal(result[["status"]], "Completed")
  expect_s3_class(result[["job"]], "fabric_job")
  expect_match(
    called_url,
    paste0(
      "/workspaces/22222222-2222-2222-2222-222222222222/",
      "items/11111111-1111-1111-1111-111111111111/",
      "jobs/instances/33333333-3333-3333-3333-333333333333"
    ),
    fixed = TRUE
  )
})

test_that("status treats a completed response with failure details as failed", {
  local_mocked_bindings(
    .fabric_job_request = function(...) {
      list(
        status_code = 200L,
        retry_after = NULL,
        body = list(
          id = "33333333-3333-3333-3333-333333333333",
          status = "Completed",
          rootActivityId = "77777777-7777-7777-7777-777777777777",
          failureReason = list(
            message = "FABRICQUERYR_INTENTIONAL_JOB_FAILURE"
          )
        )
      )
    }
  )

  result <- fabric_job_status(job_test_handle())

  expect_equal(result[["status"]], "Failed")
  expect_match(
    .fabric_job_failure_text(result[["failure_reason"]]),
    "FABRICQUERYR_INTENTIONAL_JOB_FAILURE",
    fixed = TRUE
  )
})

test_that("notebook completion without an exit reconciles scheduler failure", {
  # Uses a short wall-clock deadline.
  skip_on_cran()
  urls <- character()
  local_mocked_bindings(
    .fabric_job_request = function(
      method,
      url,
      ...,
      accepted_status = integer()
    ) {
      urls <<- c(urls, url)
      expect_equal(method, "GET")
      if (grepl("/notebooks/", url, fixed = TRUE)) {
        expect_equal(accepted_status, c(400L, 404L, 410L))
        return(list(
          status_code = 200L,
          retry_after = NULL,
          body = list(
            id = "33333333-3333-3333-3333-333333333333",
            status = "Completed"
          )
        ))
      }
      expect_equal(accepted_status, 404L)
      list(
        status_code = 200L,
        retry_after = NULL,
        body = list(
          id = "33333333-3333-3333-3333-333333333333",
          status = "Failed",
          rootActivityId = "77777777-7777-7777-7777-777777777777",
          failureReason = list(
            message = "FABRICQUERYR_INTENTIONAL_JOB_FAILURE"
          )
        )
      )
    }
  )

  condition <- rlang::catch_cnd(
    fabric_job_wait(
      job_test_handle(),
      poll_interval = 0,
      timeout = 1,
      notebook_details = TRUE
    ),
    classes = "error"
  )

  expect_s3_class(condition, "fabric_job_failed")
  expect_equal(condition[["job_status"]][["status"]], "Failed")
  expect_match(
    .fabric_job_failure_text(condition[["job_status"]][["failure_reason"]]),
    "FABRICQUERYR_INTENTIONAL_JOB_FAILURE",
    fixed = TRUE
  )
  expect_length(urls, 2L)
  expect_match(urls[[1L]], "/notebooks/", fixed = TRUE)
  expect_match(urls[[2L]], "/items/", fixed = TRUE)
})

test_that("core timestamps without an explicit UTC suffix are parsed as UTC", {
  parsed <- .fabric_job_time("2023-04-22T06:35:00.7812154")

  expect_s3_class(parsed, "POSIXct")
  expect_false(is.na(parsed))
  expect_equal(format(parsed, tz = "UTC"), "2023-04-22 06:35:00")
})

test_that("beta notebook status falls back to the Core scheduler", {
  urls <- character()
  local_mocked_bindings(
    .fabric_job_request = function(
      method,
      url,
      ...,
      accepted_status = integer()
    ) {
      urls <<- c(urls, url)
      expect_equal(method, "GET")
      if (length(urls) == 1L) {
        expect_equal(accepted_status, c(400L, 404L, 410L))
        return(list(status_code = 410L, retry_after = 5, body = list()))
      }
      expect_length(accepted_status, 0L)
      list(
        status_code = 200L,
        retry_after = 3,
        body = list(id = job_test_id, status = "InProgress")
      )
    }
  )

  result <- fabric_job_status(
    job_test_handle(),
    notebook_details = TRUE
  )

  expect_equal(result[["status"]], "InProgress")
  expect_true(result[["visible"]])
  expect_equal(result[["retry_after"]], 3)
  expect_match(urls[[1L]], "/notebooks/", fixed = TRUE)
  expect_match(urls[[2L]], "/items/", fixed = TRUE)
})

test_that("notebook status defaults to the stable Core scheduler", {
  urls <- character()
  local_mocked_bindings(
    .fabric_job_request = function(
      method,
      url,
      ...,
      accepted_status = integer()
    ) {
      urls <<- c(urls, url)
      expect_equal(method, "GET")
      expect_length(accepted_status, 0L)
      list(
        status_code = 200L,
        retry_after = NULL,
        body = list(
          id = "33333333-3333-3333-3333-333333333333",
          status = "Completed"
        )
      )
    }
  )

  result <- fabric_job_status(
    job_test_handle(),
    respect_retry_after = FALSE
  )

  expect_equal(result[["status"]], "Completed")
  expect_null(result[["exit_value"]])
  expect_length(urls, 1L)
  expect_match(urls[[1L]], "/items/", fixed = TRUE)
  expect_false(grepl("beta=", urls[[1L]], fixed = TRUE))
})

test_that("notebook detail selection validates before status requests", {
  calls <- 0L
  local_mocked_bindings(
    .fabric_job_request = function(...) {
      calls <<- calls + 1L
      stop("must not request")
    }
  )

  expect_error(
    fabric_job_status(
      job_test_handle(),
      notebook_details = NA,
      respect_retry_after = FALSE
    ),
    "`notebook_details` must be TRUE or FALSE",
    fixed = TRUE
  )
  expect_error(
    fabric_job_wait(job_test_handle(), notebook_details = "beta"),
    "`notebook_details` must be TRUE or FALSE",
    fixed = TRUE
  )
  expect_equal(calls, 0L)
})

test_that("status represents delays in both notebook job stores", {
  calls <- 0L
  local_mocked_bindings(
    .fabric_job_request = function(..., accepted_status = integer()) {
      calls <<- calls + 1L
      if (calls == 1L) {
        expect_equal(accepted_status, c(400L, 404L, 410L))
      } else {
        expect_equal(accepted_status, 404L)
      }
      list(status_code = 404L, retry_after = 5, body = list())
    }
  )

  result <- .fabric_job_get_status(
    .fabric_job_context(job_test_handle()),
    allow_not_found = TRUE,
    notebook_details = TRUE
  )

  expect_equal(result[["status"]], "NotStarted")
  expect_false(result[["visible"]])
  expect_equal(result[["retry_after"]], 5)
  expect_equal(calls, 2L)
})

test_that("wait honors Retry-After and returns a completed result", {
  responses <- list(
    list(
      status_code = 200L,
      retry_after = 4,
      body = list(id = job_test_id, status = "InProgress")
    ),
    list(
      status_code = 200L,
      retry_after = NULL,
      body = list(
        id = job_test_id,
        status = "Completed",
        properties = list(exitValue = "done")
      )
    )
  )
  index <- 0L
  elapsed <- 0
  sleeps <- numeric()
  local_mocked_bindings(
    .fabric_job_request = function(...) {
      index <<- index + 1L
      responses[[index]]
    }
  )

  result <- fabric_job_wait(
    job_test_handle(retry_after = 6),
    timeout = 30,
    .sleep = function(seconds) {
      sleeps <<- c(sleeps, seconds)
      elapsed <<- elapsed + seconds
    },
    .now = function() {
      as.POSIXct("2026-01-01", tz = "UTC") + elapsed
    }
  )

  expect_equal(result[["status"]], "Completed")
  expect_equal(sleeps, c(6, 4))
  expect_equal(index, 2L)
})

test_that("wait only sleeps the unelapsed submission Retry-After", {
  requested <- 0L
  elapsed <- 0
  submitted <- as.POSIXct("2026-01-01 00:00:00", tz = "UTC")
  job <- job_test_handle(retry_after = 60)
  job[["submitted_at"]] <- submitted
  job[["next_poll_at"]] <- submitted + 60
  local_mocked_bindings(
    .fabric_job_request = function(...) {
      requested <<- requested + 1L
      list(
        status_code = 200L,
        retry_after = NULL,
        body = list(
          id = job_test_id,
          status = "Completed",
          properties = list(exitValue = "done")
        )
      )
    }
  )

  result <- fabric_job_wait(
    job,
    timeout = 30,
    .sleep = function(seconds) {
      elapsed <<- elapsed + seconds
    },
    .now = function() submitted + 50 + elapsed
  )

  expect_equal(result[["status"]], "Completed")
  expect_equal(elapsed, 10)
  expect_equal(requested, 1L)
})

test_that("manual status honors the submission Retry-After delay", {
  requested <- FALSE
  slept <- numeric()
  submitted <- as.POSIXct("2026-01-01 00:00:00", tz = "UTC")
  job <- job_test_handle(retry_after = 7)
  job[["submitted_at"]] <- submitted
  job[["next_poll_at"]] <- submitted + 7
  local_mocked_bindings(
    .fabric_job_get_status = function(...) {
      requested <<- TRUE
      list(status = "InProgress")
    }
  )

  result <- fabric_job_status(
    job,
    .now = function() submitted + 2,
    .sleep = function(seconds) {
      slept <<- c(slept, seconds)
      invisible(NULL)
    }
  )
  expect_true(requested)
  expect_equal(result[["status"]], "InProgress")
  expect_equal(slept, 5)

  slept <- numeric()
  fabric_job_status(
    job,
    respect_retry_after = FALSE,
    .now = function() submitted,
    .sleep = function(seconds) {
      slept <<- c(slept, seconds)
      invisible(NULL)
    }
  )
  expect_length(slept, 0L)
})

test_that("manual status preserves the latest response Retry-After", {
  responses <- list(
    list(
      status_code = 200L,
      retry_after = 20,
      body = list(id = job_test_id, status = "InProgress")
    ),
    list(
      status_code = 200L,
      retry_after = NULL,
      body = list(id = job_test_id, status = "InProgress")
    )
  )
  requested <- 0L
  slept <- numeric()
  now <- as.POSIXct("2026-01-01 00:00:00", tz = "UTC")
  local_mocked_bindings(
    .fabric_job_request = function(...) {
      requested <<- requested + 1L
      response <- responses[[1L]]
      responses <<- responses[-1L]
      response
    }
  )
  job <- job_test_handle(item_type = "DataPipeline")

  first <- fabric_job_status(
    job,
    respect_retry_after = FALSE,
    .now = function() now
  )
  second <- fabric_job_status(
    first,
    .now = function() now + 5,
    .sleep = function(seconds) {
      slept <<- c(slept, seconds)
    }
  )

  expect_equal(first[["next_poll_at"]], now + 20)
  expect_equal(second[["status"]], "InProgress")
  expect_equal(slept, 15)
  expect_equal(requested, 2L)
})

test_that("wait retains a positive polling floor", {
  responses <- list(
    list(
      status_code = 200L,
      retry_after = NULL,
      body = list(id = job_test_id, status = "InProgress")
    ),
    list(
      status_code = 200L,
      retry_after = NULL,
      body = list(id = job_test_id, status = "Completed")
    )
  )
  index <- 0L
  elapsed <- 0
  sleeps <- numeric()
  local_mocked_bindings(
    .fabric_job_request = function(...) {
      index <<- index + 1L
      responses[[index]]
    }
  )

  result <- fabric_job_wait(
    job_test_handle(item_type = "DataPipeline", retry_after = NULL),
    poll_interval = 0,
    timeout = 1,
    .sleep = function(seconds) {
      sleeps <<- c(sleeps, seconds)
      elapsed <<- elapsed + seconds
    },
    .now = function() {
      as.POSIXct("2026-01-01", tz = "UTC") + elapsed
    }
  )

  expect_equal(result[["status"]], "Completed")
  expect_equal(sleeps, c(.fabric_job_poll_floor, .fabric_job_poll_floor))
  expect_true(all(sleeps > 0))
})

test_that("wait rejects fallback status completed after its deadline", {
  elapsed <- 0
  deadlines <- list()
  requests <- 0L
  started <- as.POSIXct("2026-01-01", tz = "UTC")
  local_mocked_bindings(
    .fabric_job_request = function(..., deadline = NULL) {
      requests <<- requests + 1L
      deadlines[[requests]] <<- deadline
      if (requests == 1L) {
        return(list(status_code = 404L, retry_after = NULL, body = list()))
      }
      elapsed <<- elapsed + 100
      list(
        status_code = 200L,
        retry_after = NULL,
        body = list(
          id = job_test_id,
          status = "Completed",
          properties = list(exitValue = "done")
        )
      )
    }
  )

  error <- expect_error(
    fabric_job_wait(
      job_test_handle(retry_after = NULL),
      poll_interval = 0,
      timeout = 1,
      notebook_details = TRUE,
      .sleep = function(seconds) {
        elapsed <<- elapsed + seconds
      },
      .now = function() started + elapsed
    ),
    class = "fabric_job_timeout"
  )

  expect_identical(requests, 2L)
  expect_true(all(vapply(deadlines, identical, logical(1), started + 1)))
  expect_equal(elapsed, 100 + .fabric_job_poll_floor)
  expect_identical(error[["last_status"]][["status"]], "Completed")
})

test_that("wait tolerates visibility delays until its timeout", {
  polls <- 0L
  elapsed <- 0
  local_mocked_bindings(
    .fabric_job_request = function(
      method,
      url,
      ...,
      accepted_status = integer()
    ) {
      expect_equal(method, "GET")
      expect_false(grepl("/notebooks/", url, fixed = TRUE))
      expect_equal(accepted_status, 404L)
      polls <<- polls + 1L
      if (polls <= 15L) {
        return(list(
          status_code = 404L,
          retry_after = NULL,
          body = list()
        ))
      }
      list(
        status_code = 200L,
        retry_after = NULL,
        body = list(
          id = job_test_id,
          status = "Completed",
          properties = list(exitValue = "done")
        )
      )
    }
  )

  result <- fabric_job_wait(
    job_test_handle(retry_after = NULL),
    poll_interval = 1,
    timeout = 30,
    .sleep = function(seconds) {
      elapsed <<- elapsed + seconds
    },
    .now = function() {
      as.POSIXct("2026-01-01", tz = "UTC") + elapsed
    }
  )

  expect_equal(result[["status"]], "Completed")
  expect_equal(polls, 16L)
})

test_that("wait fails fast for statuses added by the service", {
  local_mocked_bindings(
    .fabric_job_request = function(...) {
      list(
        status_code = 200L,
        retry_after = NULL,
        body = list(id = job_test_id, status = "Paused")
      )
    }
  )

  condition <- rlang::catch_cnd(
    fabric_job_wait(
      job_test_handle(),
      poll_interval = 0,
      timeout = 30
    ),
    classes = "error"
  )

  expect_s3_class(condition, "fabric_job_unknown_status")
  expect_s3_class(condition, "fabric_job_error")
  expect_equal(condition[["job_status"]][["status"]], "Paused")
  expect_match(condition[["message"]], "Paused", fixed = TRUE)
})

test_that("failed, cancelled, and deduped jobs have distinct conditions", {
  # Uses a short wall-clock deadline.
  skip_on_cran()
  cases <- c(
    Failed = "fabric_job_failed",
    Cancelled = "fabric_job_cancelled",
    Deduped = "fabric_job_deduped"
  )
  for (status in names(cases)) {
    local_mocked_bindings(
      .fabric_job_request = local({
        terminal <- status
        function(...) {
          list(
            status_code = 200L,
            retry_after = NULL,
            body = list(
              id = job_test_id,
              status = terminal,
              rootActivityId = "activity",
              failureReason = list(message = paste(terminal, "reason"))
            )
          )
        }
      })
    )
    condition <- rlang::catch_cnd(
      fabric_job_wait(
        job_test_handle(),
        poll_interval = 0,
        timeout = 1
      ),
      classes = "error"
    )
    expect_s3_class(condition, unname(cases[[status]]))
    expect_s3_class(condition, "fabric_job_error")
    expect_match(condition[["message"]], "activity", fixed = TRUE)
    expect_match(condition[["message"]], paste(status, "reason"), fixed = TRUE)
    expect_equal(condition[["job_status"]][["status"]], status)
  }
})

test_that("terminal errors can be returned for inspection", {
  # Uses a short wall-clock deadline.
  skip_on_cran()
  local_mocked_bindings(
    .fabric_job_request = function(...) {
      list(
        status_code = 200L,
        retry_after = NULL,
        body = list(id = job_test_id, status = "Failed")
      )
    }
  )

  result <- fabric_job_wait(
    job_test_handle(),
    poll_interval = 0,
    timeout = 1,
    error_on_failure = FALSE
  )
  expect_equal(result[["status"]], "Failed")
})

test_that("timeout can request cancellation and retains last status", {
  elapsed <- 0
  calls <- character()
  cancel_deadline <- NULL
  started <- as.POSIXct("2026-01-01", tz = "UTC")
  withr::local_options(fabricqueryr.wait.cleanup_timeout = 5)
  local_mocked_bindings(
    .fabric_job_request = function(method, url, ..., deadline = NULL) {
      calls <<- c(calls, paste(method, url))
      if (method == "POST") {
        cancel_deadline <<- deadline
        return(list(status_code = 202L))
      }
      list(
        status_code = 200L,
        retry_after = NULL,
        body = list(id = job_test_id, status = "InProgress")
      )
    }
  )

  condition <- rlang::catch_cnd(
    fabric_job_wait(
      job_test_handle(),
      poll_interval = 0.5,
      timeout = 1,
      cancel_on_timeout = TRUE,
      .sleep = function(seconds) {
        elapsed <<- elapsed + seconds
      },
      .now = function() {
        started + elapsed
      }
    ),
    classes = "error"
  )

  expect_s3_class(condition, "fabric_job_timeout")
  expect_true(any(grepl("/cancel$", calls)))
  expect_match(condition[["message"]], "last status: InProgress", fixed = TRUE)
  expect_true(condition[["cancel_accepted"]])
  expect_null(condition[["cancel_error"]])
  expect_identical(cancel_deadline, started + 6)
})

test_that("wait conditions retain remote cancellation failures", {
  # Uses a short wall-clock deadline.
  skip_on_cran()
  local_mocked_bindings(
    .fabric_job_cancel_context = function(...) {
      rlang::abort(
        "Fabric rejected cancellation",
        class = "fabric_job_cancel_error"
      )
    }
  )

  timed_out <- rlang::catch_cnd(
    fabric_job_wait(
      job_test_handle(),
      timeout = 0,
      cancel_on_timeout = TRUE
    ),
    classes = "error"
  )
  expect_s3_class(timed_out, "fabric_job_timeout")
  expect_false(timed_out[["cancel_accepted"]])
  expect_s3_class(timed_out[["cancel_error"]], "fabric_job_cancel_error")

  cancelled <- rlang::catch_cnd(
    fabric_job_wait(
      job_test_handle(),
      timeout = 1,
      cancel = function() TRUE
    ),
    classes = "error"
  )
  expect_s3_class(cancelled, "fabric_job_cancelled_by_caller")
  expect_false(cancelled[["cancel_accepted"]])
  expect_match(
    conditionMessage(cancelled[["cancel_error"]]),
    "Fabric rejected cancellation",
    fixed = TRUE
  )
})

test_that("cancel uses the scheduler route without automatic POST retries", {
  call <- NULL
  local_mocked_bindings(
    .fabric_job_request = function(
      method,
      url,
      credential,
      payload = NULL,
      idempotent = NULL,
      ...
    ) {
      call <<- list(
        method = method,
        url = url,
        payload = payload,
        idempotent = idempotent
      )
      list(status_code = 202L)
    }
  )

  expect_true(fabric_job_cancel(job_test_handle()))
  expect_equal(call[["method"]], "POST")
  expect_match(
    call[["url"]],
    paste0(
      "/items/11111111-1111-1111-1111-111111111111/",
      "jobs/instances/33333333-3333-3333-3333-333333333333/cancel"
    ),
    fixed = TRUE
  )
  expect_false(call[["idempotent"]])
  expect_null(call[["payload"]])
})

test_that("cancel reconciles a lost response against terminal status", {
  calls <- 0L
  local_mocked_bindings(
    .fabric_job_request = function(method, ...) {
      calls <<- calls + 1L
      if (identical(method, "POST")) {
        stop("connection closed after request")
      }
      list(
        status_code = 200L,
        retry_after = NULL,
        body = list(id = job_test_id, status = "Cancelled")
      )
    }
  )

  expect_true(fabric_job_cancel(job_test_handle(item_type = "DataPipeline")))
  expect_equal(calls, 2L)
})

test_that("status does not turn ItemNotFound into NotStarted", {
  local_mocked_bindings(
    .fabric_job_request = function(...) {
      list(
        status_code = 404L,
        retry_after = NULL,
        body = list(
          errorCode = "ItemNotFound",
          message = "The requested item was not found"
        )
      )
    }
  )

  condition <- rlang::catch_cnd(
    .fabric_job_get_status(
      .fabric_job_context(job_test_handle(item_type = "DataPipeline")),
      allow_not_found = TRUE
    ),
    classes = "error"
  )

  expect_s3_class(condition, "fabric_job_status_error")
  expect_s3_class(condition, "fabric_job_error")
  expect_equal(condition[["error_code"]], "ItemNotFound")
  expect_match(condition[["message"]], "HTTP 404", fixed = TRUE)
})

test_that("cancel reconciles JobAlreadyCompleted but preserves other errors", {
  response_code <- "JobAlreadyCompleted"
  calls <- 0L
  local_mocked_bindings(
    .fabric_job_request = function(method, ...) {
      calls <<- calls + 1L
      if (identical(method, "POST")) {
        return(list(
          status_code = 400L,
          body = list(errorCode = response_code)
        ))
      }
      list(
        status_code = 200L,
        retry_after = NULL,
        body = list(id = job_test_id, status = "Completed")
      )
    }
  )

  job <- job_test_handle(item_type = "DataPipeline")
  expect_true(fabric_job_cancel(job))
  expect_equal(calls, 2L)

  response_code <- "ItemNotFound"
  condition <- rlang::catch_cnd(fabric_job_cancel(job), classes = "error")
  expect_s3_class(condition, "fabric_job_cancel_error")
  expect_equal(condition[["error_code"]], "ItemNotFound")
  expect_match(condition[["message"]], "HTTP 400", fixed = TRUE)
  expect_equal(calls, 3L)
})

test_that("cancel rethrows ambiguous failures while the job is active", {
  local_mocked_bindings(
    .fabric_job_request = function(method, ...) {
      if (identical(method, "POST")) {
        stop("connection closed after request")
      }
      list(
        status_code = 200L,
        retry_after = NULL,
        body = list(id = job_test_id, status = "InProgress")
      )
    }
  )

  expect_error(
    fabric_job_cancel(job_test_handle(item_type = "DataPipeline")),
    "connection closed after request",
    fixed = TRUE
  )
})

test_that("job payload validation rejects ambiguous and unsafe input", {
  item_id <- "11111111-1111-1111-1111-111111111111"
  workspace_id <- "22222222-2222-2222-2222-222222222222"
  duplicate_reference <- structure(
    list("ById", "ById", item_id, workspace_id),
    names = c("referenceType", "referenceType", "itemId", "workspaceId")
  )
  duplicate_error <- rlang::catch_cnd(
    .fabric_job_validate_item_reference(duplicate_reference, "reference")
  )
  expect_s3_class(duplicate_error, "fabric_job_validation_error")

  missing_name <- structure(list("ById"), names = NA_character_)
  missing_name_error <- rlang::catch_cnd(
    .fabric_job_named_list(missing_name, "reference")
  )
  expect_s3_class(missing_name_error, "fabric_job_validation_error")

  duplicate_mount <- structure(
    list(
      "abfss://container@account/path",
      "abfss://container@account/other",
      "/mnt/data"
    ),
    names = c("source", "source", "mountPointPath")
  )
  mount_error <- rlang::catch_cnd(.fabric_job_validate_notebook_compute(
    list(mountPoints = list(duplicate_mount)),
    "Spark"
  ))
  expect_s3_class(mount_error, "fabric_job_validation_error")

  duplicate_property <- structure(
    list("spark.one", "spark.two", "value"),
    names = c("key", "key", "value")
  )
  property_error <- rlang::catch_cnd(.fabric_job_validate_notebook_compute(
    list(sparkProperties = list(duplicate_property)),
    "Spark"
  ))
  expect_s3_class(property_error, "fabric_job_validation_error")

  expect_error(
    .fabric_job_parameters(list(Name = "one", name = "two")),
    "unique ignoring case"
  )
  expect_error(
    .fabric_job_parameters(list(many = c("one", "two"))),
    "one non-missing scalar"
  )
  expect_error(
    .fabric_job_parameters(
      list(id = "not-a-guid"),
      c(id = "Unsupported")
    ),
    "Unsupported Fabric parameter type"
  )
  expect_error(
    .fabric_job_parameters(
      list(id = "not-a-guid"),
      c(id = "Guid")
    ),
    "canonical GUID"
  )
  expect_error(
    .fabric_job_parameters(
      list(count = 1.5),
      c(count = "Integer")
    ),
    "whole 32-bit"
  )
  integer_extrema <- .fabric_job_parameters(
    list(minimum = -2147483648, maximum = 2147483647),
    c(minimum = "Integer", maximum = "Integer")
  )
  expect_identical(integer_extrema[[1L]][["value"]], -2147483648)
  expect_identical(integer_extrema[[2L]][["value"]], 2147483647L)
  expect_match(
    jsonlite::toJSON(integer_extrema, auto_unbox = TRUE),
    '"value":-2147483648',
    fixed = TRUE
  )
  for (type in c("Integer", "Number", "Text", "Boolean", "Guid")) {
    expect_error(
      .fabric_job_parameters(
        list(run_date = as.Date("2026-08-07")),
        c(run_date = type)
      ),
      "use type DateTime or Automatic",
      fixed = TRUE,
      info = type
    )
  }
  automatic_date <- .fabric_job_parameters(
    list(run_date = as.Date("2026-08-07")),
    c(run_date = "Automatic")
  )[[1L]]
  expect_equal(automatic_date[["type"]], "Automatic")
  expect_equal(automatic_date[["value"]], "2026-08-07T00:00:00Z")
  posix_parameter <- .fabric_job_parameters(list(
    list(
      name = "started_at",
      value = as.POSIXct("2026-08-07 10:15:30", tz = "Europe/Amsterdam"),
      type = "DateTime"
    )
  ))[[1L]]
  expect_equal(posix_parameter[["value"]], "2026-08-07T08:15:30Z")
  length.legacy_POSIXlt <- function(x) 9L
  legacy_posixlt <- as.POSIXlt(
    "2026-08-07 10:15:30",
    tz = "Europe/Amsterdam"
  )
  class(legacy_posixlt) <- c("legacy_POSIXlt", class(legacy_posixlt))
  expect_equal(length(legacy_posixlt), 9L)
  legacy_parameter <- .fabric_job_parameters(list(
    started_at = legacy_posixlt
  ))[[1L]]
  expect_equal(legacy_parameter[["type"]], "DateTime")
  expect_equal(legacy_parameter[["value"]], "2026-08-07T08:15:30Z")
  expect_error(
    .fabric_job_parameters(list(
      started_at = as.POSIXlt(
        c("2026-08-07 10:15:30", "2026-08-08 10:15:30"),
        tz = "Europe/Amsterdam"
      )
    )),
    "one non-missing scalar",
    fixed = TRUE
  )
  expect_error(
    .fabric_job_route("Other", "../unsafe"),
    "letters, numbers"
  )
  expect_equal(
    .fabric_job_execution_data(
      target = list(workspace_id = "workspace"),
      route = list(route = "core"),
      execution_data = list(arbitrary = TRUE),
      default_lakehouse = NULL,
      default_lakehouse_workspace = NULL,
      compute = NULL,
      session_tag = NULL
    ),
    list(arbitrary = TRUE)
  )
  expect_error(
    .fabric_job_validate_spark_definition(
      list(unbounded = "payload")
    ),
    "Unsupported SparkJobDefinition"
  )
  expect_error(
    .fabric_job_validate_spark_definition(
      list(executableFile = "https://example.test/job.py")
    ),
    "executableFile must be an abfss:// URI",
    fixed = TRUE
  )
  expect_error(
    .fabric_job_validate_spark_definition(
      list(additionalLibraryUris = "https://example.test/library.jar")
    ),
    "additionalLibraryUris must be an abfss:// URI",
    fixed = TRUE
  )
  expect_silent(.fabric_job_validate_spark_definition(list()))
  expect_error(
    .fabric_job_validate_item_reference(
      list(
        referenceType = "ById",
        itemId = "not-a-guid",
        workspaceId = "22222222-2222-2222-2222-222222222222"
      ),
      "defaultLakehouse"
    ),
    "itemId.*canonical GUID format"
  )
  expect_error(
    .fabric_job_validate_item_reference(
      list(
        referenceType = "ById",
        itemId = "11111111-1111-1111-1111-111111111111",
        workspaceId = "not-a-guid"
      ),
      "attachedEnvironment"
    ),
    "workspaceId.*canonical GUID format"
  )
  expect_error(
    .fabric_job_validate_notebook_compute(
      list(unbounded = "payload"),
      "Spark"
    ),
    "Unsupported Spark"
  )
  for (compute in list(NA_character_, c("Spark", "Jupyter"))) {
    expect_error(
      .fabric_job_execution_data(
        target = list(workspace_id = "workspace"),
        route = list(route = "notebook"),
        execution_data = list(compute = compute),
        default_lakehouse = NULL,
        default_lakehouse_workspace = NULL,
        compute = NULL,
        session_tag = NULL
      ),
      "must be one non-empty string",
      class = "fabric_job_validation_error"
    )
  }
  expect_error(
    .fabric_job_validate_notebook_compute(
      list(highConcurrencyModeOptions = list(sessionTag = "shared")),
      "Spark"
    ),
    "enabled` is required",
    fixed = TRUE
  )
  expect_silent(
    .fabric_job_validate_notebook_compute(
      list(
        highConcurrencyModeOptions = list(
          enabled = TRUE,
          sessionTag = "team A / run-1.0"
        )
      ),
      "Spark"
    )
  )
  expect_silent(.fabric_job_validate_notebook_compute(
    list(
      name = "validated-session",
      driverMemory = "28g",
      driverCores = 4L,
      executorMemory = "56g",
      executorCores = 8L,
      numExecutors = 2L,
      jars = "abfss://container@account/path/library.jar",
      sparkProperties = list(list(key = "spark.key", value = "value")),
      instancePool = list(name = "pool", type = "Workspace"),
      mountPoints = list(list(
        source = "abfss://container@account/path",
        mountPointPath = "/mnt/data"
      ))
    ),
    "Spark"
  ))
  expect_error(
    .fabric_job_validate_notebook_compute(
      list(driverCores = "banana"),
      "Spark"
    ),
    "Spark driverCores must be one of"
  )
  expect_error(
    .fabric_job_validate_notebook_compute(list(driverMemory = "30g"), "Spark"),
    "Spark driverMemory must be one of"
  )
  expect_error(
    .fabric_job_validate_notebook_compute(list(numExecutors = 0), "Spark"),
    "positive whole number"
  )
  expect_error(
    .fabric_job_validate_notebook_compute(
      list(jars = "https://example.test/library.jar"),
      "Spark"
    ),
    "abfss:// URI",
    fixed = TRUE
  )
  expect_error(
    .fabric_job_validate_notebook_compute(
      list(mountPoints = list(list(source = "abfss://account/path"))),
      "Spark"
    ),
    "source and mountPointPath"
  )
  expect_error(
    .fabric_job_validate_notebook_compute(
      list(sparkProperties = list(list(key = "spark.key"))),
      "Spark"
    ),
    "key and value"
  )
  expect_error(
    .fabric_job_validate_notebook_compute(
      list(instancePool = list(type = "Workspace")),
      "Spark"
    ),
    "needs an id or name"
  )
  expect_error(
    .fabric_job_validate_notebook_compute(list(numCores = -1), "Jupyter"),
    "Jupyter numCores must be one of"
  )
  for (invalid_tag in list(
    "",
    NA_character_,
    c("one", "two"),
    42
  )) {
    expect_error(
      .fabric_job_nonempty(invalid_tag, "session_tag"),
      "non-empty string"
    )
  }
  expect_silent(
    .fabric_job_nonempty("team A / run-1.0", "session_tag")
  )
})

test_that("print methods do not expose credentials", {
  job <- job_test_handle()
  job_text <- capture.output(print(job))
  instance <- .fabric_job_instance(
    list(id = job[["id"]], status = "Completed"),
    .fabric_job_context(job),
    retry_after = NULL,
    visible = TRUE
  )
  instance_text <- capture.output(print(instance))

  expect_match(paste(job_text, collapse = "\n"), "fabric_job")
  expect_false(any(grepl("test-token", job_text, fixed = TRUE)))
  expect_match(paste(instance_text, collapse = "\n"), "Completed")
  expect_false(any(grepl("test-token", instance_text, fixed = TRUE)))
})

test_that("job status parsing rejects malformed service responses", {
  context <- .fabric_job_context(job_test_handle())
  for (body in list("not-an-object", list(status = 42), list(status = ""))) {
    expect_error(
      .fabric_job_instance(body, context, NULL, TRUE),
      class = "fabric_job_protocol_error"
    )
  }
  expect_error(
    .fabric_job_instance(
      list(status = "Completed", properties = "not-an-object"),
      context,
      NULL,
      TRUE
    ),
    class = "fabric_job_protocol_error"
  )
  expect_error(
    .fabric_job_instance(
      list(status = "Completed", startTimeUtc = "not-a-time"),
      context,
      NULL,
      TRUE
    ),
    class = "fabric_job_protocol_error"
  )
  expect_null(.fabric_job_error_code("not-an-object"))
})
test_that("job payloads preserve nested null positions", {
  value <- list(
    executionData = list(
      first = NULL,
      required = 1,
      middle = NULL,
      nested = list(NULL, 2, NULL),
      last = NULL
    )
  )
  expect_identical(.fabric_job_preserve_json_arrays(value), value)
  expect_identical(
    jsonlite::toJSON(
      .fabric_job_preserve_json_arrays(value),
      auto_unbox = TRUE,
      null = "null"
    ),
    jsonlite::toJSON(value, auto_unbox = TRUE, null = "null")
  )
})
test_that("Core parameter jobs recover accepted collection locations once", {
  history_calls <- 0L
  submissions <- 0L
  now <- as.POSIXct("2026-08-30 12:00:00", tz = "UTC")
  local_mocked_bindings(
    .fabric_job_request = function(...) {
      submissions <<- submissions + 1L
      list(
        status_code = 202L,
        location = paste0(
          "https://api.fabric.test/v1/workspaces/workspace/items/item/",
          "jobs/instances?jobType=Execute"
        ),
        retry_after = 0,
        request_id = "55555555-5555-5555-5555-555555555555",
        body = list()
      )
    },
    .httr2_collection = function(...) {
      history_calls <<- history_calls + 1L
      if (history_calls == 1L) {
        return(list())
      }
      list(list(
        rootActivityId = "55555555-5555-5555-5555-555555555555",
        id = "33333333-3333-3333-3333-333333333333",
        itemId = "11111111-1111-1111-1111-111111111111",
        jobType = "Execute",
        invokeType = "Manual",
        startTimeUtc = "2026-08-30T12:00:00Z"
      ))
    }
  )
  job <- fabric_job_run(
    job_test_item("Dataflow"),
    job_type = "Execute",
    parameters = list(label = "unit"),
    token = "test-token",
    api_base = "https://api.fabric.test/v1",
    .sleep = function(seconds) {
      now <<- now + seconds
    },
    .now = function() now
  )
  expect_identical(job[["id"]], "33333333-3333-3333-3333-333333333333")
  expect_identical(submissions, 1L)
  expect_gte(history_calls, 2L)
})
test_that("job recovery budgets start after the initial Retry-After wait", {
  for (retry_after in c(60, 90)) {
    now <- as.POSIXct("2026-08-30 12:00:00", tz = "UTC")
    started <- now
    calls <- 0L
    local_mocked_bindings(
      .fabric_job_request = function(...) {
        list(
          status_code = 202L,
          location = "/jobs/instances?jobType=RunNotebook",
          retry_after = retry_after,
          body = list(),
          request_id = "55555555-5555-5555-5555-555555555555"
        )
      },
      .httr2_collection = function(
        ...,
        deadline = NULL,
        .now = NULL,
        .sleep = NULL
      ) {
        calls <<- calls + 1L
        if (calls == 1L) {
          return(list())
        }
        expect_equal(deadline, started + retry_after + 60)
        expect_identical(.now(), now)
        if (calls == 2L) {
          return(list())
        }
        list(list(
          id = "33333333-3333-3333-3333-333333333333",
          rootActivityId = "55555555-5555-5555-5555-555555555555",
          jobType = "RunNotebook",
          startTimeUtc = "2026-08-30T12:00:00Z"
        ))
      }
    )
    job <- fabric_job_run(
      job_test_item(),
      parameters = list(label = "unit"),
      token = "test-token",
      api_base = "https://api.fabric.test/v1",
      .sleep = function(seconds) {
        now <<- now + seconds
      },
      .now = function() now
    )
    expect_identical(job[["id"]], "33333333-3333-3333-3333-333333333333")
    expect_equal(now, started + retry_after + 1)
  }
})
test_that("character DateTime parameters validate calendar and clock values", {
  for (value in c(
    "2026-02-30T00:00:00Z",
    "2026-02-29T00:00:00Z",
    "2026-04-31T00:00:00Z",
    "2026-01-01T24:00:00Z",
    "2026-01-01T12:60:00Z",
    "2026-01-01T12:00:60Z"
  )) {
    expect_snapshot(
      .fabric_job_parameters(
        list(watermark = value),
        c(watermark = "DateTime")
      ),
      error = TRUE
    )
  }
  value <- "2024-02-29T23:59:59Z"
  expect_identical(
    .fabric_job_parameters(list(watermark = value), c(watermark = "DateTime"))[[
      1L
    ]][["value"]],
    value
  )
})

test_that("job date-times reject fractional seconds before serialization", {
  timestamp <- as.POSIXct("2026-08-07 12:34:56", tz = "UTC") + 0.75
  for (value in list(timestamp, as.POSIXlt(timestamp))) {
    for (type in c("DateTime", "Automatic")) {
      expect_snapshot(
        .fabric_job_parameters(list(watermark = value), c(watermark = type)),
        error = TRUE
      )
    }
  }
  expect_identical(
    .fabric_job_parameters(list(watermark = trunc(timestamp, "secs")))[[
      1L
    ]][["value"]],
    "2026-08-07T12:34:56Z"
  )
})
