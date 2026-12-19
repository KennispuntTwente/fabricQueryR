# Fabric integration coverage: execution and management of scheduled jobs

test_that("an enabled Fabric schedule executes its notebook parameters", {
  manifest <- fabric_test_manifest()
  token <- fabric_test_token_provider()
  fixture <- fabric_test_manifest_item(manifest, "JobFixtures")
  item <- list(
    id = fixture[["id"]],
    workspaceId = manifest[["workspace_id"]],
    type = fixture[["type"]]
  )
  marker <- paste0("scheduled-", kusto_ingestion_source_id())
  seen <- vapply(
    fabric_job_instances(item, token = token),
    `[[`,
    character(1),
    "id"
  )
  start <- trunc(Sys.time(), "secs") + 120
  schedule <- fabric_job_schedule_create(
    item,
    fabric_job_schedule_config(
      "Cron",
      start_time = start,
      end_time = start + 600,
      time_zone = "UTC",
      interval = 60L
    ),
    enabled = TRUE,
    # RunNotebook schedules use the workload's String type, not REST's Text.
    execution_data = list(
      executionData = list(compute = "Spark"),
      parameters = list(
        list(name = "mode", value = "success", type = "String"),
        list(name = "marker", value = marker, type = "String")
      )
    ),
    token = token
  )
  on.exit(
    fabric_job_schedule_delete(item, schedule, confirm = TRUE, token = token),
    add = TRUE
  )

  deadline <- Sys.time() + 1200
  matched <- NULL
  repeat {
    history <- fabric_job_instances(item, token = token)
    for (instance in history) {
      if (
        instance[["id"]] %in%
          seen ||
          !identical(instance[["invoke_type"]], "Scheduled") ||
          !identical(instance[["status"]], "Completed")
      ) {
        next
      }
      completed <- fabric_job_status(
        instance,
        notebook_details = TRUE,
        respect_retry_after = FALSE
      )
      if (
        identical(
          completed[["exit_value"]],
          paste0("fabricqueryr-job-success:", marker)
        )
      ) {
        matched <- completed
        break
      }
      if (!is.null(completed[["exit_value"]]) && nzchar(completed[["exit_value"]])) {
        seen <- c(seen, instance[["id"]])
      }
    }
    if (!is.null(matched)) {
      break
    }
    if (Sys.time() >= deadline) {
      rlang::abort(
        "Enabled schedule did not return its unique notebook marker in time"
      )
    }
    Sys.sleep(5)
  }
  expect_identical(matched[["status"]], "Completed")
  expect_identical(matched[["invoke_type"]], "Scheduled")
  expect_identical(
    matched[["exit_value"]],
    paste0("fabricqueryr-job-success:", marker)
  )
  expect_gte(as.numeric(matched[["start_time"]]), as.numeric(start))
})

test_that("Fabric job history and daily and weekly schedules complete a lifecycle", {
  manifest <- fabric_test_manifest()
  token <- fabric_test_token_provider()
  fixture <- fabric_test_manifest_item(manifest, "TestPipeline")
  item <- list(
    id = fixture[["id"]],
    workspaceId = manifest[["workspace_id"]],
    type = fixture[["type"]],
    displayName = fixture[["display_name"]]
  )

  submitted <- fabric_job_run(item, token = token)
  on.exit(try(fabric_job_cancel(submitted), silent = TRUE), add = TRUE)
  known <- fabric_job_wait(submitted, timeout = 1200, cancel_on_timeout = TRUE)
  expect_identical(known[["status"]], "Completed")
  history <- fabric_test_eventually(
    function() fabric_job_instances(item, token = token),
    ready = function(instances) {
      any(vapply(
        instances,
        function(instance) identical(instance[["id"]], known[["id"]]),
        logical(1)
      ))
    }
  )
  expect_s3_class(history, "fabric_job_instance_list")
  expect_true(length(history) >= 1L)
  expect_true(all(vapply(
    history,
    inherits,
    logical(1),
    what = "fabric_job_instance"
  )))
  terminal_history <- Filter(
    function(instance) {
      identical(instance[["id"]], known[["id"]]) &&
        identical(instance[["status"]], "Completed")
    },
    history
  )
  expect_length(terminal_history, 1L)
  historical <- terminal_history[[1L]]
  refreshed <- fabric_job_status(historical, respect_retry_after = FALSE)
  expect_equal(refreshed[["id"]], historical[["id"]])
  waited <- fabric_job_wait(
    historical,
    poll_interval = 2,
    timeout = 120,
    error_on_failure = FALSE
  )
  expect_s3_class(waited, "fabric_job_instance")
  expect_equal(waited[["id"]], historical[["id"]])

  start <- as.POSIXct(Sys.Date() + 2, tz = "UTC")
  end <- start + (14 * 24 * 60 * 60)
  created_ids <- character()
  on.exit(
    {
      for (id in created_ids) {
        try(
          fabric_job_schedule_delete(
            item,
            id,
            confirm = TRUE,
            token = token
          ),
          silent = TRUE
        )
      }
    },
    add = TRUE
  )

  daily_configuration <- fabric_job_schedule_config(
    "Daily",
    start_time = start,
    end_time = end,
    time_zone = "UTC",
    times = "03:17"
  )
  daily <- fabric_job_schedule_create(
    item,
    daily_configuration,
    enabled = TRUE,
    token = token
  )
  created_ids <- c(created_ids, daily[["id"]])
  expect_true(daily[["enabled"]])
  expect_equal(daily[["job_type"]], "Execute")

  disabled <- fabric_job_schedule_update(
    item,
    daily,
    enabled = FALSE,
    token = token
  )
  expect_false(disabled[["enabled"]])
  expect_equal(disabled[["state"]], "Disabled")

  weekly_configuration <- fabric_job_schedule_config(
    "Weekly",
    start_time = start,
    end_time = end,
    time_zone = "UTC",
    times = "04:23",
    weekdays = c("Tuesday", "Saturday")
  )
  weekly <- fabric_job_schedule_create(
    item,
    weekly_configuration,
    enabled = FALSE,
    token = token
  )
  created_ids <- c(created_ids, weekly[["id"]])
  expect_false(weekly[["enabled"]])

  schedules <- fabric_job_schedules(item, token = token)
  listed_ids <- vapply(schedules, `[[`, character(1), "id")
  expect_true(all(c(daily[["id"]], weekly[["id"]]) %in% listed_ids))

  for (schedule in schedules[vapply(
    schedules,
    function(x) {
      x[["id"]] %in% c(daily[["id"]], weekly[["id"]])
    },
    logical(1)
  )]) {
    configuration <- schedule[["configuration"]]
    configuration[["localTimeZoneId"]] <- "W. Europe Standard Time"
    updated <- fabric_job_schedule_update(
      item,
      schedule,
      configuration = configuration,
      enabled = FALSE,
      token = token
    )
    expect_identical(updated[["time_zone_id"]], configuration[["localTimeZoneId"]])
  }

  expect_true(fabric_job_schedule_delete(
    item,
    daily,
    confirm = TRUE,
    token = token
  ))
  created_ids <- setdiff(created_ids, daily[["id"]])
  expect_true(fabric_job_schedule_delete(
    item,
    weekly,
    confirm = TRUE,
    token = token
  ))
  created_ids <- setdiff(created_ids, weekly[["id"]])
})

test_that("Cron and monthly Fabric schedules complete live lifecycles", {
  manifest <- fabric_test_manifest()
  token <- fabric_test_token_provider()
  fixture <- fabric_test_manifest_item(manifest, "TestPipeline")
  item <- list(
    id = fixture[["id"]],
    workspaceId = manifest[["workspace_id"]],
    type = fixture[["type"]],
    displayName = fixture[["display_name"]]
  )
  start <- as.POSIXct(Sys.Date() + 2, tz = "UTC")
  end <- start + (90 * 24 * 60 * 60)
  configurations <- list(
    Cron = fabric_job_schedule_config(
      "Cron",
      start_time = start,
      end_time = end,
      time_zone = "UTC",
      interval = 37L
    ),
    Monthly = fabric_job_schedule_config(
      "Monthly",
      start_time = start,
      end_time = end,
      time_zone = "UTC",
      times = "06:37",
      recurrence = 1L,
      day_of_month = 15L
    ),
    OrdinalMonthly = fabric_job_schedule_config(
      "Monthly",
      start_time = start,
      end_time = end,
      time_zone = "UTC",
      times = "07:43",
      recurrence = 2L,
      week_index = "Third",
      weekday = "Wednesday"
    )
  )
  created_ids <- character()
  on.exit(
    {
      for (id in created_ids) {
        try(
          fabric_job_schedule_delete(
            item,
            id,
            confirm = TRUE,
            token = token
          ),
          silent = TRUE
        )
      }
    },
    add = TRUE
  )

  created <- lapply(configurations, function(configuration) {
    schedule <- fabric_job_schedule_create(
      item,
      configuration,
      enabled = FALSE,
      token = token
    )
    created_ids <<- c(created_ids, schedule[["id"]])
    schedule
  })

  expect_false(created[["Cron"]][["enabled"]])
  expect_equal(created[["Cron"]][["type"]], "Cron")
  expect_equal(created[["Cron"]][["configuration"]][["interval"]], 37L)
  expect_false(created[["Monthly"]][["enabled"]])
  expect_equal(created[["Monthly"]][["type"]], "Monthly")
  configuration <- created[["Monthly"]][["configuration"]]
  configuration[["localTimeZoneId"]] <- "W. Europe Standard Time"
  updated <- fabric_job_schedule_update(
    item,
    created[["Monthly"]],
    configuration = configuration,
    token = token
  )
  expect_identical(updated[["time_zone_id"]], configuration[["localTimeZoneId"]])
  expect_equal(created[["Monthly"]][["configuration"]][["recurrence"]], 1L)
  expect_equal(
    created[["Monthly"]][["configuration"]][["occurrence"]][["occurrenceType"]],
    "DayOfMonth"
  )
  expect_equal(created[["Monthly"]][["configuration"]][["occurrence"]][["dayOfMonth"]], 15L)
  expect_false(created[["OrdinalMonthly"]][["enabled"]])
  expect_equal(created[["OrdinalMonthly"]][["type"]], "Monthly")
  expect_equal(created[["OrdinalMonthly"]][["configuration"]][["recurrence"]], 2L)
  expect_equal(
    created[["OrdinalMonthly"]][["configuration"]][["occurrence"]][["occurrenceType"]],
    "OrdinalWeekday"
  )
  expect_equal(
    created[["OrdinalMonthly"]][["configuration"]][["occurrence"]][["weekIndex"]],
    "Third"
  )
  expect_equal(
    created[["OrdinalMonthly"]][["configuration"]][["occurrence"]][["weekday"]],
    "Wednesday"
  )

  schedules <- fabric_job_schedules(item, token = token)
  listed_ids <- vapply(schedules, `[[`, character(1), "id")
  expect_true(all(created_ids %in% listed_ids))

  for (schedule in created) {
    expect_true(fabric_job_schedule_delete(
      item,
      schedule,
      confirm = TRUE,
      token = token
    ))
    created_ids <- setdiff(created_ids, schedule[["id"]])
  }
})

test_that("disabled schedule updates preserve numeric execution data in Fabric", {
  manifest <- fabric_test_manifest()
  token <- fabric_test_token_provider()
  fixture <- fabric_test_manifest_item(manifest, "JobFixtures")
  item <- list(
    id = fixture[["id"]],
    workspaceId = manifest[["workspace_id"]],
    type = fixture[["type"]]
  )
  start <- as.POSIXct(Sys.Date() + 2, tz = "UTC")
  configuration <- fabric_job_schedule_config(
    "Daily",
    start_time = start,
    end_time = start + 14 * 86400,
    time_zone = "UTC",
    times = "05:41"
  )
  schedule <- fabric_job_schedule_create(
    item,
    configuration,
    enabled = FALSE,
    execution_data = list(
      parameters = list(list(
        name = "precision_probe",
        value = bit64::as.integer64("9007199254740993"),
        type = "Number"
      ))
    ),
    token = token
  )
  on.exit(
    fabric_job_schedule_delete(item, schedule, confirm = TRUE, token = token),
    add = TRUE
  )
  before <- attr(schedule, "fabric_execution_data_json", exact = TRUE)
  before_configuration <- attr(
    schedule,
    "fabric_configuration_json",
    exact = TRUE
  )
  expect_match(before, "9007199254740993", fixed = TRUE)
  expect_match(before_configuration, '"type":"Daily"', fixed = TRUE)
  listed <- Filter(
    function(candidate) identical(candidate[["id"]], schedule[["id"]]),
    fabric_job_schedules(item, token = token)
  )
  expect_length(listed, 1L)
  if (!is.null(listed[[1L]][["execution_data"]])) {
    expect_identical(
      listed[[1L]][["execution_data"]][["parameters"]][[1L]][["value"]],
      "9007199254740993"
    )
    expect_identical(
      listed[[1L]][["raw"]][["executionData"]][["parameters"]][[1L]][["value"]],
      "9007199254740993"
    )
  } else {
    message(
      "Fabric omitted optional executionData from the schedule collection"
    )
  }
  updated <- fabric_job_schedule_update(
    item,
    schedule,
    enabled = FALSE,
    token = token
  )
  expect_identical(
    attr(updated, "fabric_execution_data_json", exact = TRUE),
    before
  )
  expect_identical(
    attr(updated, "fabric_configuration_json", exact = TRUE),
    before_configuration
  )
  expect_identical(updated[["enabled"]], FALSE)
})

test_that("notebook and Spark schedule defaults complete live lifecycles", {
  manifest <- fabric_test_manifest()
  token <- fabric_test_token_provider()
  cases <- list(
    JobFixtures = "RunNotebook",
    TestSparkJob = "SparkJob"
  )
  start <- as.POSIXct(Sys.Date() + 2, tz = "UTC")
  configuration <- fabric_job_schedule_config(
    "Daily",
    start_time = start,
    end_time = start + (14 * 24 * 60 * 60),
    time_zone = "UTC",
    times = "05:41"
  )
  created <- list()
  on.exit(
    {
      for (entry in created) {
        try(
          fabric_job_schedule_delete(
            entry[["item"]],
            entry[["id"]],
            confirm = TRUE,
            token = token
          ),
          silent = TRUE
        )
      }
    },
    add = TRUE
  )

  for (name in names(cases)) {
    fixture <- fabric_test_manifest_item(manifest, name)
    item <- list(
      id = fixture[["id"]],
      workspaceId = manifest[["workspace_id"]],
      type = fixture[["type"]],
      displayName = fixture[["display_name"]]
    )
    schedule <- fabric_job_schedule_create(
      item,
      configuration,
      enabled = FALSE,
      token = token
    )
    created[[length(created) + 1L]] <- list(item = item, id = schedule[["id"]])

    expect_identical(schedule[["job_type"]], cases[[name]], info = name)
    listed <- fabric_job_schedules(item, token = token)
    expect_true(
      schedule[["id"]] %in% vapply(listed, `[[`, character(1), "id"),
      info = name
    )
  }

  for (entry in created) {
    expect_true(fabric_job_schedule_delete(
      entry[["item"]],
      entry[["id"]],
      confirm = TRUE,
      token = token
    ))
  }
  created <- list()
})
