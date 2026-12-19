test_that("job history follows Fabric pagination and returns refreshable records", {
  calls <- character()
  pages <- list(
    list(
      value = list(list(
        id = "33333333-3333-3333-3333-333333333333",
        itemId = "11111111-1111-1111-1111-111111111111",
        jobType = "RunNotebook",
        invokeType = "Scheduled",
        status = "Completed",
        startTimeUtc = "2026-08-13T10:00:00Z",
        endTimeUtc = "2026-08-13T10:01:00Z"
      )),
      continuationToken = "next page"
    ),
    list(
      value = list(list(
        id = "55555555-5555-5555-5555-555555555555",
        itemId = "11111111-1111-1111-1111-111111111111",
        jobType = "FutureNotebookJob",
        invokeType = "FutureInvocation",
        status = "FutureStatus"
      ))
    )
  )
  local_mocked_bindings(
    .httr2_json = function(req, ...) {
      calls <<- c(calls, req[["url"]])
      pages[[length(calls)]]
    }
  )

  history <- fabric_job_instances(
    scheduler_test_item(),
    token = "test-token",
    api_base = "https://api.fabric.microsoft.com/v1"
  )

  expect_s3_class(history, "fabric_job_instance_list")
  expect_length(history, 2L)
  expect_s3_class(history[[1L]], "fabric_job_instance")
  expect_equal(history[[1L]][["invoke_type"]], "Scheduled")
  expect_equal(history[[2L]][["invoke_type"]], "FutureInvocation")
  expect_equal(history[[2L]][["status"]], "FutureStatus")
  expect_match(calls[[1L]], "/jobs/instances$", perl = TRUE)
  expect_match(calls[[2L]], "continuationToken=next%20page", fixed = TRUE)

  local_mocked_bindings(
    .fabric_job_request = function(...) {
      list(
        status_code = 200L,
        retry_after = NULL,
        body = list(
          id = history[[1L]][["id"]],
          status = "Completed",
          jobType = "RunNotebook"
        )
      )
    }
  )
  refreshed <- fabric_job_status(history[[1L]], respect_retry_after = FALSE)
  expect_s3_class(refreshed, "fabric_job_instance")
  expect_equal(refreshed[["id"]], history[[1L]][["id"]])

  waited <- fabric_job_wait(
    history[[1L]],
    poll_interval = 0,
    timeout = 1,
    .sleep = function(seconds) invisible(seconds),
    .now = function() as.POSIXct("2026-08-24", tz = "UTC")
  )
  expect_s3_class(waited, "fabric_job_instance")
  expect_equal(waited[["id"]], history[[1L]][["id"]])
  expect_equal(waited[["status"]], "Completed")
})

test_that("schedule constructors cover every documented configuration", {
  default_cron <- fabric_job_schedule_config(
    start_time = "2026-10-01T00:00:00Z",
    end_time = "2027-10-01T00:00:00Z",
    interval = 30L
  )
  cron <- scheduler_test_configuration("Cron")
  daily <- scheduler_test_configuration("Daily")
  weekly <- scheduler_test_configuration("Weekly")
  monthly <- scheduler_test_configuration("Monthly")
  ordinal <- fabric_job_schedule_config(
    "Monthly",
    start_time = "2026-10-01T00:00:00Z",
    end_time = "2027-10-01T00:00:00Z",
    times = c("08:00", "17:30"),
    recurrence = 1L,
    week_index = "second",
    weekday = "Friday"
  )

  expect_equal(default_cron[["type"]], "Cron")
  expect_s3_class(cron, "fabric_job_schedule_config")
  expect_identical(cron[["interval"]], 15L)
  expect_equal(daily[["times"]], "09:30")
  expect_equal(weekly[["weekdays"]], c("Monday", "Thursday"))
  expect_equal(monthly[["occurrence"]][["occurrenceType"]], "DayOfMonth")
  expect_identical(monthly[["occurrence"]][["dayOfMonth"]], 15L)
  expect_equal(ordinal[["occurrence"]][["occurrenceType"]], "OrdinalWeekday")
  expect_equal(ordinal[["occurrence"]][["weekIndex"]], "Second")
  expect_equal(ordinal[["occurrence"]][["weekday"]], "Friday")
})

test_that("boundaries use the schedule zone independently of the process time zone", {
  old_timezone <- Sys.getenv("TZ", unset = NA_character_)
  on.exit({
    if (is.na(old_timezone)) {
      Sys.unsetenv("TZ")
    } else {
      Sys.setenv(TZ = old_timezone)
    }
  })
  Sys.setenv(TZ = "Pacific/Auckland")

  configuration <- fabric_job_schedule_config(
    "Daily",
    start_time = "2026-03-29T01:30:00+01:00",
    end_time = "2026-10-25T03:30:00+01:00",
    time_zone = "W. Europe Standard Time",
    times = "02:30"
  )

  expect_equal(configuration[["startDateTime"]], "2026-03-29T01:30:00")
  expect_equal(configuration[["endDateTime"]], "2026-10-25T03:30:00")
  expect_equal(configuration[["localTimeZoneId"]], "W. Europe Standard Time")
})

test_that("schedule boundaries must identify exactly one instant", {
  zone <- "W. Europe Standard Time"
  expect_error(
    fabric_job_schedule_config(
      "Cron", "2026-10-25T02:15:00+01:00", "2026-10-25T02:45:00+02:00",
      zone, interval = 1L
    ),
    "ambiguous"
  )
  config <- list(
    type = "Cron", interval = 1L, localTimeZoneId = zone,
    startDateTime = "2026-03-29T02:05:00", endDateTime = "2026-10-25T02:30:00"
  )
  expect_error(.fabric_job_schedule_configuration(config), "nonexistent")
  config[["startDateTime"]] <- "2026-03-29T03:00:00"
  expect_error(.fabric_job_schedule_configuration(config), "ambiguous")
  config[["endDateTime"]] <- "2026-10-25T03:00:00"
  expect_identical(.fabric_job_schedule_configuration(config)[["interval"]], 1L)
})

test_that("listing schedules preserves ambiguous and skipped local times without guessing UTC", {
  original <- scheduler_test_response()
  original[["configuration"]][["endDateTime"]] <- "2027-01-01T10:00:00.250Z"
  local_mocked_bindings(.httr2_collection = function(...) list(original))
  times <- c(ambiguous = "2026-10-25T02:10:01Z", nonexistent = "2026-03-29T02:30:00")
  for (reason in names(times)) {
    original[["configuration"]][["startDateTime"]] <- times[[reason]]
    expect_warning(
      records <- fabric_job_schedules(scheduler_test_item(), token = "mock"),
      reason, class = "fabric_schedule_time_warning"
    )
    record <- records[[1L]]
    expect_identical(record[["raw"]], original)
    expect_s3_class(record[["start_time"]], "POSIXct")
    expect_true(is.na(record[["start_time"]]))
    expect_equal(record[["end_time"]], as.POSIXct("2027-01-01 09:00:00", tz = "UTC") + 0.25)
    expect_error(.fabric_job_schedule_configuration(record[["configuration"]]), reason)
  }
  original[["configuration"]][["startDateTime"]] <- "2026-05-01T12:30:00+blah"
  expect_error(
    fabric_job_schedules(scheduler_test_item(), token = "mock"),
    class = "fabric_job_schedule_protocol_error"
  )
})

test_that("a schedule with an ambiguous end time can still be disabled", {
  current <- scheduler_test_response()
  current[["configuration"]][["endDateTime"]] <- "2026-10-25T02:15:00Z"
  local_mocked_bindings(.fabric_job_request = function(method, ..., payload = NULL) {
    if (method == "GET") return(list(status_code = 200L, body = current))
    expect_identical(method, "PATCH")
    expect_identical(payload[["configuration"]][["endDateTime"]], "2026-10-25T02:15:00")
    list(status_code = 200L, body = c(list(id = current[["id"]]), payload))
  })
  disabled <- suppressWarnings(fabric_job_schedule_update(
    scheduler_test_item(), current[["id"]], enabled = FALSE, token = "test"
  ))
  expect_false(disabled[["enabled"]])
  expect_true(is.na(disabled[["end_time"]]))
})

test_that("legacy instants convert once and local boundaries round trip across DST", {
  old <- scheduler_test_configuration("Daily")
  old[["startDateTime"]] <- "2026-01-01T10:00:00Z"
  old[["endDateTime"]] <- "2026-07-01T10:00:00Z"
  config <- .fabric_job_schedule_configuration(old)
  expect_identical(config[["startDateTime"]], "2026-01-01T11:00:00")
  expect_identical(config[["endDateTime"]], "2026-07-01T12:00:00")
  expect_identical(.fabric_job_schedule_configuration(config), config)
  body <- scheduler_test_response(configuration = config)
  body[["configuration"]][["startDateTime"]] <- "2026-01-01T11:00:00Z"
  fetched <- .fabric_job_schedule_record(body, list())
  expect_equal(fetched[["start_time"]], as.POSIXct("2026-01-01 10:00:00", tz = "UTC"))
  expect_equal(fetched[["end_time"]], as.POSIXct("2026-07-01 10:00:00", tz = "UTC"))
  expect_identical(fetched[["configuration"]], unclass(config))
  old[["localTimeZoneId"]] <- "Pacific Standard Time"
  expect_identical(
    .fabric_job_schedule_configuration(old)[["startDateTime"]],
    "2026-01-01T02:00:00"
  )
  old[["localTimeZoneId"]] <- "Unknown Time"
  expect_error(.fabric_job_schedule_configuration(old), "Cannot resolve")
})

test_that("schedule boundaries reject fractional seconds explicitly", {
  timestamp <- as.POSIXct("2026-01-01 00:00:00", tz = "UTC") + 0.75
  for (value in list(
    timestamp,
    as.POSIXlt(timestamp),
    "2026-01-01T00:00:00.75Z",
    "2026-01-01T01:00:00.000000001+01:00"
  )) {
    expect_snapshot(
      fabric_job_schedule_config(
        "Daily",
        start_time = value,
        end_time = "2027-01-01T00:00:00Z",
        times = "09:00"
      ),
      error = TRUE
    )
  }
  expect_identical(
    .fabric_schedule_utc("2026-01-01T01:00:00.000+01:00", "start_time"),
    "2026-01-01T00:00:00Z"
  )
  expect_snapshot(
    .fabric_schedule_utc(timestamp, "end_time"),
    error = TRUE
  )
})

test_that("known schedule inputs are validated before requests", {
  expect_error(
    fabric_job_schedule_config(
      "Daily",
      start_time = "2026-01-01T00:00:00",
      end_time = "2027-01-01T00:00:00Z",
      times = "09:00"
    ),
    "explicit offset"
  )
  expect_error(
    fabric_job_schedule_config(
      "Daily",
      start_time = "2027-01-01T00:00:00Z",
      end_time = "2026-01-01T00:00:00Z",
      times = "09:00"
    ),
    "later than"
  )
  expect_error(
    fabric_job_schedule_config(
      "Weekly",
      start_time = "2026-01-01T00:00:00Z",
      end_time = "2027-01-01T00:00:00Z",
      times = "24:00",
      weekdays = "Monday"
    ),
    "HH:MM"
  )
  expect_error(
    fabric_job_schedule_config(
      "Weekly",
      start_time = "2026-01-01T00:00:00Z",
      end_time = "2027-01-01T00:00:00Z",
      times = "09:00",
      weekdays = c("Monday", "monday")
    ),
    "unique values"
  )
  expect_error(
    fabric_job_schedule_config(
      "Monthly",
      start_time = "2026-01-01T00:00:00Z",
      end_time = "2027-01-01T00:00:00Z",
      times = "09:00",
      recurrence = 13L,
      day_of_month = 1L
    ),
    "1 through 12"
  )
})

test_that("schedule constructors reject arguments from other known shapes", {
  common <- list(
    start_time = "2026-01-01T00:00:00Z",
    end_time = "2027-01-01T00:00:00Z"
  )
  incompatible <- list(
    Cron = list(interval = 15L, times = "09:00"),
    Daily = list(times = "09:00", interval = 15L),
    Weekly = list(
      times = "09:00",
      weekdays = "Monday",
      recurrence = 1L
    ),
    Monthly = list(
      times = "09:00",
      recurrence = 1L,
      day_of_month = 1L,
      weekdays = "Monday"
    )
  )

  for (type in names(incompatible)) {
    expect_error(
      do.call(
        fabric_job_schedule_config,
        c(list(type = type), common, incompatible[[type]])
      ),
      paste0(type, " schedules do not use"),
      class = "fabric_job_validation_error",
      info = type
    )
  }
})

test_that("known raw schedule shapes reject cross-type fields", {
  daily <- unclass(scheduler_test_configuration("Daily"))
  daily[["interval"]] <- 15L
  expect_error(
    .fabric_job_schedule_configuration(daily),
    "Daily schedule configuration contains incompatible fields: `interval`",
    class = "fabric_job_validation_error"
  )

  monthly <- unclass(scheduler_test_configuration("Monthly"))
  monthly[["occurrence"]][["weekIndex"]] <- "First"
  monthly[["occurrence"]][["weekday"]] <- "Monday"
  expect_error(
    .fabric_job_schedule_configuration(monthly),
    "DayOfMonth occurrence contains incompatible fields",
    class = "fabric_job_validation_error"
  )

  ordinal <- unclass(fabric_job_schedule_config(
    "Monthly",
    start_time = "2026-01-01T00:00:00Z",
    end_time = "2027-01-01T00:00:00Z",
    times = "09:00",
    recurrence = 1L,
    week_index = "First",
    weekday = "Monday"
  ))
  ordinal[["occurrence"]][["dayOfMonth"]] <- 1L
  expect_error(
    .fabric_job_schedule_configuration(ordinal),
    "OrdinalWeekday occurrence contains incompatible fields: `dayOfMonth`",
    class = "fabric_job_validation_error"
  )
})

test_that("known schedule shapes preserve unrecognized future fields", {
  daily <- unclass(scheduler_test_configuration("Daily"))
  daily[["futureServiceField"]] <- list(version = 2L)

  normalized <- .fabric_job_schedule_configuration(daily)

  expect_identical(normalized[["futureServiceField"]], list(version = 2L))
})

test_that("schedule listing normalizes common fields and preserves future data", {
  future <- list(
    id = "33333333-3333-3333-3333-333333333333",
    enabled = FALSE,
    autoDisabled = TRUE,
    configuration = list(
      type = "EventDriven",
      eventSource = list(kind = "FutureSource")
    ),
    futureProperty = list(kept = TRUE)
  )
  local_mocked_bindings(
    .httr2_collection = function(url, ...) {
      expect_match(url, "/jobs/RunNotebook/schedules$", perl = TRUE)
      list(future)
    }
  )

  schedules <- fabric_job_schedules(
    scheduler_test_item(),
    token = "test-token"
  )

  expect_s3_class(schedules, "fabric_job_schedule_list")
  expect_s3_class(schedules[[1L]], "fabric_job_schedule")
  expect_equal(schedules[[1L]][["type"]], "EventDriven")
  expect_true(schedules[[1L]][["auto_disabled"]])
  expect_equal(schedules[[1L]][["state"]], "AutoDisabled")
  expect_true(schedules[[1L]][["raw"]][["futureProperty"]][["kept"]])
})

test_that("schedule listing preserves large integers across response pages", {
  values <- c("9007199254740993", "-9007199254740993")
  calls <- character()
  local_mocked_bindings(.httr2_perform = function(req, ...) {
    calls <<- c(calls, req[["url"]])
    page <- length(calls)
    body <- paste0(
      '{"value":[{"id":"33333333-3333-3333-3333-333333333333",',
      '"enabled":false,"configuration":{"type":"FutureType"},',
      '"executionData":{"parameters":[{"name":"precision_probe",',
      '"value":',
      values[[page]],
      ',"type":"Number"}]}}]',
      if (page == 1L) ',"continuationToken":"next page"',
      '}'
    )
    httr2::response(
      status_code = 200L,
      url = req[["url"]],
      headers = list(`content-type` = "application/json"),
      body = charToRaw(body)
    )
  })

  schedules <- fabric_job_schedules(scheduler_test_item(), token = "test-token")

  expect_length(schedules, 2L)
  expect_match(calls[[2L]], "continuationToken=next%20page", fixed = TRUE)
  for (index in seq_along(values)) {
    expect_identical(
      schedules[[index]][["execution_data"]][["parameters"]][[1L]][["value"]],
      values[[index]]
    )
    expect_identical(
      schedules[[index]][["raw"]][["executionData"]][["parameters"]][[1L]][["value"]],
      values[[index]]
    )
  }
})

test_that("schedule auto-disabled text markers normalize case and separators", {
  response <- scheduler_test_response(enabled = FALSE)
  local_mocked_bindings(.httr2_collection = function(...) list(response))
  for (field in c("state", "status")) {
    for (marker in c(
      "AutoDisabled",
      "AUTO_DISABLED",
      "auto-disabled",
      "auto disabled"
    )) {
      response[[field]] <- marker
      schedule <- fabric_job_schedules(
        scheduler_test_item(),
        token = "test-token"
      )[[1L]]
      expect_identical(schedule[["state"]], "AutoDisabled")
      expect_identical(schedule[["auto_disabled"]], TRUE)
    }
    response[[field]] <- NULL
  }
  response[["state"]] <- NA_character_
  schedule <- fabric_job_schedules(
    scheduler_test_item(),
    token = "test-token"
  )[[1L]]
  expect_identical(schedule[["auto_disabled"]], NA)
  expect_identical(schedule[["state"]], "Disabled")
})

test_that("schedule responses require a usable configuration object", {
  context <- list(
    workspace_id = "22222222-2222-2222-2222-222222222222",
    item_id = "11111111-1111-1111-1111-111111111111",
    item_type = "Notebook",
    job_type = "RunNotebook"
  )
  malformed <- list(
    list(
      id = "33333333-3333-3333-3333-333333333333",
      enabled = TRUE
    ),
    list(
      id = "33333333-3333-3333-3333-333333333333",
      enabled = TRUE,
      configuration = NULL
    ),
    list(
      id = "33333333-3333-3333-3333-333333333333",
      enabled = TRUE,
      configuration = list()
    ),
    list(
      id = "33333333-3333-3333-3333-333333333333",
      enabled = TRUE,
      configuration = list(type = c("Daily", "Weekly"))
    )
  )

  for (body in malformed) {
    expect_error(
      .fabric_job_schedule_response(
        list(status_code = 200L, body = body),
        context,
        expected_status = 200L
      ),
      class = "fabric_job_schedule_protocol_error"
    )
  }
})

test_that("schedule creation sends the documented payload and preserves arrays", {
  call <- NULL
  configuration <- scheduler_test_configuration("Weekly")
  local_mocked_bindings(
    .fabric_job_request = function(
      method,
      url,
      credential,
      payload,
      idempotent,
      ...
    ) {
      call <<- list(
        method = method,
        url = url,
        payload = payload,
        idempotent = idempotent
      )
      list(
        status_code = 201L,
        body = scheduler_test_response(
          configuration = payload[["configuration"]],
          enabled = payload[["enabled"]],
          execution_data = payload[["executionData"]]
        )
      )
    }
  )

  schedule <- fabric_job_schedule_create(
    scheduler_test_item(),
    configuration,
    execution_data = list(parameters = list(marker = "scheduled")),
    token = "test-token"
  )

  expect_s3_class(schedule, "fabric_job_schedule")
  expect_equal(call[["method"]], "POST")
  expect_match(call[["url"]], "/jobs/RunNotebook/schedules$", perl = TRUE)
  expect_false(call[["idempotent"]])
  expect_equal(call[["payload"]][["configuration"]][["type"]], "Weekly")
  expect_equal(schedule[["execution_data"]][["parameters"]][["marker"]], "scheduled")

  json <- jsonlite::toJSON(
    .fabric_job_preserve_json_arrays(call[["payload"]]),
    auto_unbox = TRUE,
    null = "null"
  )
  expect_match(json, '"times":["09:30"]', fixed = TRUE)
  expect_identical(
    jsonlite::fromJSON(json, simplifyVector = FALSE)[["executionData"]],
    list(parameters = list(marker = "scheduled"))
  )
  expect_match(
    json,
    '"weekdays":["Monday","Thursday"]',
    fixed = TRUE
  )

  fabric_job_schedule_create(
    scheduler_test_item(),
    configuration,
    execution_data = list(),
    token = "test-token"
  )
  empty_json <- fabric_json_serialize(
    .fabric_job_preserve_json_arrays(call[["payload"]]),
    auto_unbox = TRUE,
    null = "null"
  )
  expect_match(empty_json, '"executionData":{}', fixed = TRUE)
  expect_false(grepl('"executionData":[]', empty_json, fixed = TRUE))
})

test_that("schedule requests preserve the complete workload execution subtree", {
  request <- NULL
  execution_data <- list(
    parameters = list(marker = "scheduled"),
    files = list(input = "data.csv"),
    nested = list(
      times = list(start = "09:00"),
      parameters = list(flag = TRUE)
    ),
    computeConfiguration = list(jars = list(primary = "library.jar"))
  )
  local_mocked_bindings(.httr2_perform = function(req, ...) {
    request <<- req
    httr2::response(
      if (identical(req[["method"]], "POST")) 201L else 200L,
      headers = list(`content-type` = "application/json"),
      body = charToRaw(jsonlite::toJSON(
        scheduler_test_response(),
        auto_unbox = TRUE
      ))
    )
  })
  schedule <- fabric_job_schedule_create(
    scheduler_test_item(),
    scheduler_test_configuration(),
    execution_data = execution_data,
    token = "test-token"
  )
  body <- jsonlite::fromJSON(
    rawToChar(request[["body"]][["data"]]),
    simplifyVector = FALSE
  )
  expect_identical(body[["executionData"]], execution_data)
  fabric_job_schedule_update(
    scheduler_test_item(),
    schedule,
    execution_data = execution_data,
    token = "test-token"
  )
  body <- jsonlite::fromJSON(
    rawToChar(request[["body"]][["data"]]),
    simplifyVector = FALSE
  )
  expect_identical(body[["executionData"]], execution_data)
})

test_that("unknown future schedule types use the documented escape hatch", {
  configuration <- list(
    type = "EventDriven",
    source = list(kind = "OneLakeEvent"),
    futureArray = c("one", "two")
  )
  payload <- NULL
  local_mocked_bindings(
    .fabric_job_request = function(..., payload) {
      payload <<- payload
      list(
        status_code = 201L,
        body = list(
          id = "33333333-3333-3333-3333-333333333333",
          enabled = TRUE,
          configuration = payload[["configuration"]]
        )
      )
    }
  )

  schedule <- fabric_job_schedule_create(
    scheduler_test_item(),
    configuration,
    token = "test-token"
  )

  expect_equal(payload[["configuration"]], configuration)
  expect_equal(schedule[["type"]], "EventDriven")
  expect_equal(schedule[["configuration"]][["source"]][["kind"]], "OneLakeEvent")
})

test_that("copying raw Fabric schedules preserves local times in winter and summer", {
  item <- scheduler_test_item()
  raw <- list(
    type = "Weekly", times = list("09:30"), weekdays = list("Monday"),
    localTimeZoneId = "W. Europe Standard Time",
    startDateTime = "2027-01-01T09:00:00Z", endDateTime = "2027-07-01T10:00:00Z"
  )
  original <- scheduler_test_response(configuration = raw)
  sent <- list()
  local_mocked_bindings(
    .httr2_collection = function(...) list(original),
    .fabric_job_request = function(method, ..., payload = NULL) {
      if (method == "GET") return(list(status_code = 200L, body = original))
      sent[[method]] <<- payload[["configuration"]]
      list(
        status_code = if (method == "POST") 201L else 200L,
        body = scheduler_test_response(configuration = payload[["configuration"]])
      )
    }
  )
  fetched <- fabric_job_schedules(item, token = "mock")[[1L]]
  created <- fabric_job_schedule_create(item, fetched[["raw"]][["configuration"]], token = "mock")
  updated <- fabric_job_schedule_update(
    item, fetched, configuration = fetched[["raw"]][["configuration"]], token = "mock"
  )
  expect_identical(fetched[["raw"]][["configuration"]], raw)
  expect_identical(unclass(sent[["POST"]]), fetched[["configuration"]])
  expect_identical(unclass(sent[["PATCH"]]), fetched[["configuration"]])
  expect_equal(created[["start_time"]], as.POSIXct("2027-01-01 08:00:00", tz = "UTC"))
  expect_equal(updated[["end_time"]], as.POSIXct("2027-07-01 08:00:00", tz = "UTC"))

  raw[["startDateTime"]] <- "2027-03-28T02:30:00Z"
  expect_error(fabric_job_schedule_create(item, raw, token = "mock"), "nonexistent")
})

test_that("fetched schedule configurations can be edited and resubmitted", {
  for (type in c("Daily", "Weekly", "Monthly")) {
    configuration <- unclass(scheduler_test_configuration(type))
    configuration[["startDateTime"]] <- "2026-10-01T00:00:00"
    configuration[["endDateTime"]] <- "2027-10-01T00:00:00"
    configuration[["times"]] <- as.list(configuration[["times"]])
    if (type == "Weekly") {
      configuration[["weekdays"]] <- as.list(configuration[["weekdays"]])
    }
    original <- scheduler_test_response(configuration = configuration)
    sent <- NULL
    local_mocked_bindings(
      .httr2_collection = function(...) list(original),
      .fabric_job_request = function(..., payload = NULL) {
        if (is.null(payload)) {
          return(list(status_code = 200L, body = original))
        }
        sent <<- payload[["configuration"]]
        list(
          status_code = 200L,
          body = scheduler_test_response(configuration = sent)
        )
      }
    )
    fetched <- fabric_job_schedules(scheduler_test_item(), token = "token")[[
      1L
    ]]
    edited <- fetched[["configuration"]]
    edited[["localTimeZoneId"]] <- "W. Europe Standard Time"
    updated <- fabric_job_schedule_update(
      scheduler_test_item(),
      fetched,
      configuration = edited,
      token = "token"
    )
    expect_identical(fetched[["raw"]][["configuration"]], configuration)
    expect_identical(sent[["startDateTime"]], "2026-10-01T00:00:00")
    expect_identical(sent[["times"]], unlist(configuration[["times"]]))
    expect_identical(updated[["time_zone_id"]], "W. Europe Standard Time")
    if (type == "Weekly") {
      expect_identical(sent[["weekdays"]], unlist(configuration[["weekdays"]]))
    }
    if (type == "Monthly") {
      expect_identical(sent[["occurrence"]], configuration[["occurrence"]])
    }
  }
})

test_that("a schedule update rejects mismatched IDs before reusing a response", {
  id <- "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"
  calls <- character()
  mismatch <- "GET"
  local_mocked_bindings(
    .fabric_job_request = function(method, ...) {
      calls <<- c(calls, method)
      body <- if (identical(method, mismatch)) {
        scheduler_test_response()
      } else {
        scheduler_test_response(id = toupper(id))
      }
      list(status_code = 200L, body = body)
    }
  )
  disable <- function() {
    fabric_job_schedule_update(scheduler_test_item(), id, enabled = FALSE, token = "test")
  }
  expect_error(disable(), class = "fabric_job_schedule_protocol_error")
  expect_identical(calls, "GET")
  calls <- character()
  mismatch <- "PATCH"
  expect_error(disable(), class = "fabric_job_schedule_protocol_error")
  expect_identical(calls, c("GET", "PATCH"))
  mismatch <- NULL
  expect_identical(tolower(disable()[["id"]]), id)
})

test_that("partial schedule updates preserve service-required fields", {
  calls <- list()
  service_configuration <- scheduler_test_configuration("Daily")
  service_configuration[["startDateTime"]] <- "2026-10-01T00:00:00"
  service_configuration[["endDateTime"]] <- "2027-10-01T00:00:00"
  service_configuration[["times"]] <- list("09:30")
  current <- scheduler_test_response(
    configuration = service_configuration,
    enabled = TRUE,
    execution_data = list(parameters = list(marker = "keep"))
  )
  local_mocked_bindings(
    .fabric_job_request = function(
      method,
      url,
      credential,
      payload = NULL,
      idempotent,
      ...
    ) {
      calls[[length(calls) + 1L]] <<- list(
        method = method,
        url = url,
        payload = payload,
        idempotent = idempotent
      )
      if (identical(method, "GET")) {
        return(list(status_code = 200L, body = current))
      }
      list(
        status_code = 200L,
        body = c(
          list(id = current[["id"]]),
          payload,
          list(createdDateTime = current[["createdDateTime"]])
        )
      )
    }
  )

  schedule <- fabric_job_schedule_update(
    scheduler_test_item(),
    current[["id"]],
    enabled = FALSE,
    token = "test-token"
  )

  expect_equal(vapply(calls, `[[`, character(1), "method"), c("GET", "PATCH"))
  expect_true(calls[[2L]][["idempotent"]])
  expect_false(calls[[2L]][["payload"]][["enabled"]])
  expect_equal(calls[[2L]][["payload"]][["configuration"]][["type"]], "Daily")
  expect_equal(
    calls[[2L]][["payload"]][["configuration"]][["startDateTime"]],
    "2026-10-01T00:00:00"
  )
  expect_equal(calls[[2L]][["payload"]][["configuration"]][["times"]], "09:30")
  expect_equal(
    calls[[2L]][["payload"]][["executionData"]][["parameters"]][["marker"]],
    "keep"
  )
  expect_false(schedule[["enabled"]])
  expect_equal(schedule[["state"]], "Disabled")
})

test_that("schedule updates preserve execution data for omitted and null input", {
  payloads <- list()
  current <- scheduler_test_response(
    execution_data = list(parameters = list(marker = "preserved"))
  )
  local_mocked_bindings(
    .fabric_job_request = function(
      method,
      url,
      credential,
      payload = NULL,
      ...
    ) {
      if (identical(method, "GET")) {
        return(list(status_code = 200L, body = current))
      }
      payloads[[length(payloads) + 1L]] <<- payload
      list(status_code = 200L, body = c(list(id = current[["id"]]), payload))
    }
  )

  fabric_job_schedule_update(
    scheduler_test_item(),
    current[["id"]],
    enabled = FALSE,
    token = "test-token"
  )
  fabric_job_schedule_update(
    scheduler_test_item(),
    current[["id"]],
    configuration = scheduler_test_configuration(),
    enabled = FALSE,
    execution_data = NULL,
    token = "test-token"
  )

  expect_true("executionData" %in% names(payloads[[1L]]))
  expect_equal(
    payloads[[1L]][["executionData"]][["parameters"]][["marker"]],
    "preserved"
  )
  expect_true("executionData" %in% names(payloads[[2L]]))
  expect_equal(
    payloads[[2L]][["executionData"]][["parameters"]][["marker"]],
    "preserved"
  )
})

test_that("schedule owners are checked before reading, updating or deleting", {
  item <- scheduler_test_item()
  schedule <- .fabric_job_schedule_record(scheduler_test_response(), job_test_handle())
  calls <- 0L
  local_mocked_bindings(
    .fabric_job_request = function(...) {
      calls <<- calls + 1L
      list(status_code = 204L)
    }
  )
  for (field in c("workspace_id", "item_id", "job_type")) {
    other <- schedule
    other[[field]] <- if (field == "job_type") {
      "OtherJob"
    } else {
      "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"
    }
    expect_error(
      fabric_job_schedule_update(item, other, job_type = "RunNotebook", token = "mock"),
      class = "fabric_job_context_error"
    )
    expect_error(
      fabric_job_schedule_delete(
        item, other, confirm = TRUE, job_type = "RunNotebook", token = "mock"
      ),
      class = "fabric_job_context_error"
    )
  }
  expect_identical(calls, 0L)
  expect_true(fabric_job_schedule_delete(item, schedule, confirm = TRUE, token = "mock"))
  expect_identical(calls, 1L)
})

test_that("schedule deletion requires confirmation and uses the exact route", {
  schedule_id <- "33333333-3333-3333-3333-333333333333"
  expect_error(
    fabric_job_schedule_delete(
      scheduler_test_item(),
      schedule_id,
      token = "test-token"
    ),
    "confirm = TRUE",
    class = "fabric_job_schedule_confirmation_error"
  )

  call <- NULL
  local_mocked_bindings(
    .fabric_job_request = function(method, url, credential, ...) {
      call <<- list(method = method, url = url, arguments = list(...))
      list(status_code = 200L, body = NULL)
    }
  )
  expect_true(fabric_job_schedule_delete(
    scheduler_test_item(),
    schedule_id,
    confirm = TRUE,
    token = "test-token"
  ))
  expect_equal(call[["method"]], "DELETE")
  expect_match(
    call[["url"]],
    paste0("/jobs/RunNotebook/schedules/", schedule_id, "$"),
    perl = TRUE
  )
  expect_false(call[["arguments"]][["idempotent"]])
  expect_false(call[["arguments"]][["parse_json"]])
  expect_null(call[["arguments"]][["accepted_status"]])
})

test_that("schedule deletion distinguishes a missing schedule from a missing item", {
  body <- '{"errorCode":"ScheduleNotFound"}'
  httr2::local_mocked_responses(function(req) {
    httr2::response(status_code = 404L, url = req[["url"]], body = charToRaw(body),
                    headers = list("Content-Type" = "application/json"))
  })
  delete <- function() fabric_job_schedule_delete(
    scheduler_test_item(),
    "33333333-3333-3333-3333-333333333333",
    confirm = TRUE,
    token = "test-token"
  )
  expect_true(delete())
  for (body in c('{"errorCode":"ItemNotFound"}', '{}', '')) {
    expect_error(delete(), class = "fabric_http_error")
  }
})

test_that("workloads infer their documented schedule job type", {
  urls <- character()
  local_mocked_bindings(
    .httr2_collection = function(url, ...) {
      urls <<- c(urls, url)
      list()
    }
  )

  fabric_job_schedules(
    scheduler_test_item("Notebook"),
    token = "test-token"
  )
  fabric_job_schedules(
    scheduler_test_item("SparkJobDefinition"),
    token = "test-token"
  )
  fabric_job_schedules(
    scheduler_test_item("DataPipeline"),
    token = "test-token"
  )
  fabric_job_schedules(
    scheduler_test_item("pipeline"),
    token = "test-token"
  )
  fabric_job_schedules(
    scheduler_test_item("Dataflow"),
    token = "test-token"
  )
  fabric_job_schedules(
    scheduler_test_item("DataBuildToolJob"),
    token = "test-token"
  )
  fabric_job_schedules(
    scheduler_test_item("SparkJobDefinition"),
    job_type = "ScheduledSparkJob",
    token = "test-token"
  )

  expect_match(urls[[1L]], "/jobs/RunNotebook/schedules$", perl = TRUE)
  expect_match(urls[[2L]], "/jobs/SparkJob/schedules$", perl = TRUE)
  expect_match(urls[[3L]], "/jobs/Execute/schedules$", perl = TRUE)
  expect_match(urls[[4L]], "/jobs/Execute/schedules$", perl = TRUE)
  expect_match(urls[[5L]], "/jobs/Execute/schedules$", perl = TRUE)
  expect_match(urls[[6L]], "/jobs/Execute/schedules$", perl = TRUE)
  expect_match(urls[[7L]], "/jobs/ScheduledSparkJob/schedules$", perl = TRUE)
})

test_that("semantic model schedules require the Power BI dataset API", {
  expect_snapshot(
    error = TRUE,
    fabric_job_schedules(
      scheduler_test_item("SemanticModel"),
      token = "test-token"
    )
  )
  expect_identical(
    .fabric_job_schedule_type("SemanticModel", "FutureRefresh"),
    "FutureRefresh"
  )
})

test_that("Lakehouse schedules require an explicit workload job type", {
  requests <- 0L
  local_mocked_bindings(
    .fabric_job_request = function(...) {
      requests <<- requests + 1L
      stop("A request should not be sent")
    }
  )

  expect_error(
    fabric_job_schedule_create(
      scheduler_test_item("Lakehouse"),
      scheduler_test_configuration(),
      token = "test-token"
    ),
    "explicit.*job_type",
    class = "fabric_job_schedule_job_type_required"
  )
  expect_identical(requests, 0L)
})

test_that("Lakehouse schedules preserve an explicit materialized-view route", {
  call <- NULL
  execution_data <- list(
    mlvExecutionDefinitionId = "44444444-4444-4444-4444-444444444444"
  )
  local_mocked_bindings(
    .fabric_job_request = function(method, url, credential, payload, ...) {
      call <<- list(method = method, url = url, payload = payload)
      list(
        status_code = 201L,
        body = scheduler_test_response(
          configuration = payload[["configuration"]],
          enabled = payload[["enabled"]],
          execution_data = payload[["executionData"]]
        )
      )
    }
  )

  schedule <- fabric_job_schedule_create(
    scheduler_test_item("Lakehouse"),
    scheduler_test_configuration(),
    job_type = "RefreshMaterializedLakeViews",
    execution_data = execution_data,
    token = "test-token"
  )

  expect_identical(call[["method"]], "POST")
  expect_match(
    call[["url"]],
    "/jobs/RefreshMaterializedLakeViews/schedules$",
    perl = TRUE
  )
  expect_identical(call[["payload"]][["executionData"]], execution_data)
  expect_identical(schedule[["job_type"]], "RefreshMaterializedLakeViews")
})

test_that("DataPipeline schedule creation uses and records Execute", {
  call <- NULL
  local_mocked_bindings(
    .fabric_job_request = function(method, url, credential, payload, ...) {
      call <<- list(method = method, url = url)
      list(
        status_code = 201L,
        body = scheduler_test_response(
          configuration = payload[["configuration"]],
          enabled = payload[["enabled"]]
        )
      )
    }
  )

  schedule <- fabric_job_schedule_create(
    scheduler_test_item("DataPipeline"),
    scheduler_test_configuration(),
    token = "test-token"
  )

  expect_equal(call[["method"]], "POST")
  expect_match(call[["url"]], "/jobs/Execute/schedules$", perl = TRUE)
  expect_equal(schedule[["job_type"]], "Execute")
})

test_that("Dataflow schedule creation defaults to Execute", {
  call <- NULL
  local_mocked_bindings(
    .fabric_job_request = function(method, url, credential, payload, ...) {
      call <<- list(method = method, url = url)
      list(
        status_code = 201L,
        body = scheduler_test_response(
          configuration = payload[["configuration"]],
          enabled = payload[["enabled"]]
        )
      )
    }
  )

  schedule <- fabric_job_schedule_create(
    scheduler_test_item("Dataflow"),
    scheduler_test_configuration(),
    token = "test-token"
  )

  expect_equal(call[["method"]], "POST")
  expect_match(call[["url"]], "/jobs/Execute/schedules$", perl = TRUE)
  expect_equal(schedule[["job_type"]], "Execute")
})

test_that("Dataflow ApplyChanges schedules remain explicit", {
  call <- NULL
  local_mocked_bindings(
    .fabric_job_request = function(method, url, credential, payload, ...) {
      call <<- list(method = method, url = url)
      list(
        status_code = 201L,
        body = scheduler_test_response(
          configuration = payload[["configuration"]],
          enabled = payload[["enabled"]]
        )
      )
    }
  )

  schedule <- fabric_job_schedule_create(
    scheduler_test_item("Dataflow"),
    scheduler_test_configuration(),
    job_type = "ApplyChanges",
    token = "test-token"
  )

  expect_equal(call[["method"]], "POST")
  expect_match(call[["url"]], "/jobs/ApplyChanges/schedules$", perl = TRUE)
  expect_equal(schedule[["job_type"]], "ApplyChanges")
})

test_that("schedule records retain custom job types for later operations", {
  calls <- character()
  schedule <- structure(
    list(
      id = "33333333-3333-3333-3333-333333333333",
      job_type = "ScheduledSparkJob"
    ),
    class = "fabric_job_schedule"
  )
  local_mocked_bindings(
    .fabric_job_request = function(method, url, credential, ...) {
      calls <<- c(calls, url)
      list(status_code = 200L, body = NULL)
    }
  )

  fabric_job_schedule_delete(
    scheduler_test_item("SparkJobDefinition"),
    schedule,
    confirm = TRUE,
    token = "test-token"
  )

  expect_match(calls[[1L]], "/jobs/ScheduledSparkJob/schedules/", fixed = TRUE)
})

test_that("schedule updates preserve untouched service JSON exactly", {
  configuration_json <- paste0(
    '{"type":"FutureNumeric","integer":9007199254740993,',
    '"decimal":12345678901234567890.1234500,',
    '"exponent":9.007199254740993e15,"negativeZero":-0.0,',
    '"underflow":1e-400,"overflow":1e400}'
  )
  execution_json <- paste0(
    '{"id":9007199254740993,"max":9223372036854775807,',
    '"min":-9223372036854775808,',
    '"decimal":12345678901234567890.123456789012345,',
    '"exponent":9.007199254740993e15,"tiny":1e-400,"huge":1e400,',
    '"zero":-0.0,"trailing":1.23000,"nested":[null,{"value":2.00}],',
    '"empty":{},"array":[],"text":"number 123, brace } and quote \\\""}'
  )
  incoming <- paste0(
    '{"id":"44444444-4444-4444-4444-444444444444","enabled":true,',
    '"configuration":',
    configuration_json,
    ',',
    '"executionData":',
    execution_json,
    '}'
  )
  outgoing <- character()
  local_mocked_bindings(.httr2_perform = function(req, ...) {
    if (identical(req[["method"]], "PATCH")) {
      outgoing <<- c(
        outgoing,
        if (identical(req[["body"]][["type"]], "raw")) {
          rawToChar(req[["body"]][["data"]])
        } else if (identical(req[["body"]][["type"]], "string")) {
          req[["body"]][["data"]]
        } else {
          as.character(jsonlite::toJSON(
            req[["body"]][["data"]],
            auto_unbox = TRUE,
            null = "null",
            digits = 22
          ))
        }
      )
    }
    httr2::response(
      200L,
      headers = list("content-type" = "application/json"),
      body = charToRaw(incoming)
    )
  })

  for (arguments in list(list(enabled = FALSE), list(execution_data = NULL))) {
    do.call(
      fabric_job_schedule_update,
      c(
        list(
          item = scheduler_test_item(),
          schedule_id = "44444444-4444-4444-4444-444444444444",
          token = "test-token",
          api_base = "https://api.fabric.test/v1"
        ),
        arguments
      )
    )
  }

  expect_length(outgoing, 2L)
  for (body in outgoing) {
    expect_identical(jsonlite::validate(body), TRUE)
    expect_match(
      body,
      paste0('"configuration":', configuration_json),
      fixed = TRUE
    )
    expect_match(body, paste0('"executionData":', execution_json), fixed = TRUE)
  }
  expect_identical(jsonlite::fromJSON(outgoing[[1L]])[["enabled"]], FALSE)
})

test_that("explicit schedule execution data replaces preserved numeric JSON", {
  incoming <- paste0(
    '{"id":"44444444-4444-4444-4444-444444444444","enabled":true,',
    '"configuration":{"type":"Cron","interval":1},',
    '"executionData":{"id":9007199254740993}}'
  )
  outgoing <- NULL
  local_mocked_bindings(.httr2_perform = function(req, ...) {
    if (identical(req[["method"]], "PATCH")) {
      outgoing <<- req[["body"]][["data"]]
    }
    httr2::response(
      200L,
      headers = list("content-type" = "application/json"),
      body = charToRaw(incoming)
    )
  })

  fabric_job_schedule_update(
    scheduler_test_item(),
    "44444444-4444-4444-4444-444444444444",
    execution_data = list(id = "exact text", ratio = pi),
    token = "test-token",
    api_base = "https://api.fabric.test/v1"
  )

  outgoing <- rawToChar(outgoing)
  expect_match(
    outgoing,
    '"configuration":{"type":"Cron","interval":1}',
    fixed = TRUE
  )
  expect_identical(
    jsonlite::fromJSON(outgoing, simplifyVector = FALSE)[["executionData"]],
    list(id = "exact text", ratio = pi)
  )
})

test_that("explicit schedule configuration replaces preserved JSON", {
  configuration_json <- paste0(
    '{"type":"FutureNumeric","integer":9007199254740993,',
    '"decimal":12345678901234567890.1234500}'
  )
  incoming <- paste0(
    '{"id":"44444444-4444-4444-4444-444444444444","enabled":true,',
    '"configuration":',
    configuration_json,
    '}'
  )
  outgoing <- NULL
  local_mocked_bindings(.httr2_perform = function(req, ...) {
    if (identical(req[["method"]], "PATCH")) {
      outgoing <<- rawToChar(req[["body"]][["data"]])
    }
    httr2::response(
      200L,
      headers = list("content-type" = "application/json"),
      body = charToRaw(incoming)
    )
  })

  fabric_job_schedule_update(
    scheduler_test_item(),
    "44444444-4444-4444-4444-444444444444",
    configuration = list(type = "FutureNumeric", marker = "replacement"),
    token = "test-token",
    api_base = "https://api.fabric.test/v1"
  )

  expect_false(grepl(configuration_json, outgoing, fixed = TRUE))
  expect_identical(
    jsonlite::fromJSON(outgoing, simplifyVector = FALSE)[["configuration"]],
    list(type = "FutureNumeric", marker = "replacement")
  )
})

test_that("schedule JSON preservation respects escaping and member boundaries", {
  for (value in c("null", "{}", "[]", "true", "-0.0", "1e-400")) {
    input <- paste0(
      '{"nested":{"executionData":123},"label":"\\u03c0",',
      '"execution\\u0044ata": ',
      value,
      ',"after":[1,2]}'
    )
    expect_identical(.fabric_job_json_member(input, "executionData"), value)
  }
  value <- '[ 9007199254740993, {"quoted\\\"key":"\\\\ {} [] : 123"}, null ]'
  expect_identical(
    .fabric_job_json_member(
      paste0('{"executionData":', value, '}'),
      "executionData"
    ),
    value
  )
  expect_null(.fabric_job_json_member(
    '{"nested":{"executionData":1}}',
    "executionData"
  ))
  expect_identical(
    .fabric_job_json_member(
      '{"configuration":{"integer":9007199254740993}}',
      "configuration"
    ),
    '{"integer":9007199254740993}'
  )
  expect_snapshot(error = TRUE, {
    .fabric_job_json_member(
      '{"executionData":1,"execution\\u0044ata":2}',
      "executionData"
    )
  })
  expect_snapshot(error = TRUE, {
    .fabric_job_json_member('{"executionData":', "executionData")
  })
})

test_that("schedule response and print methods do not expose credentials", {
  context <- list(
    workspace_id = "22222222-2222-2222-2222-222222222222",
    item_id = "11111111-1111-1111-1111-111111111111",
    item_type = "Notebook",
    job_type = "RunNotebook"
  )
  schedule <- .fabric_job_schedule_record(scheduler_test_response(), context)
  text <- capture.output(print(schedule))

  expect_match(paste(text, collapse = "\n"), "fabric_job_schedule")
  expect_false(any(grepl("test-token", text, fixed = TRUE)))
  expect_s3_class(schedule[["created_time"]], "POSIXct")
})
