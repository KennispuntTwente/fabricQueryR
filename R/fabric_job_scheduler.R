.fabric_schedule_types <- c("Cron", "Daily", "Weekly", "Monthly")
.fabric_schedule_weekdays <- c(
  "Monday",
  "Tuesday",
  "Wednesday",
  "Thursday",
  "Friday",
  "Saturday",
  "Sunday"
)
.fabric_schedule_week_indices <- c(
  "First",
  "Second",
  "Third",
  "Fourth",
  "Fifth"
)

#' Inspect Microsoft Fabric job history
#'
#' Lists recent and active job instances for a Fabric item. All pages returned by
#' Fabric are collected, and each result can be passed directly to
#' [fabric_job_status()], [fabric_job_wait()], or [fabric_job_cancel()].
#'
#' @param item Item GUID, exact display name, or an item object returned by a
#'   discovery function. A discovered object is recommended because it includes
#'   the item type and workspace ID.
#' @param workspace Workspace GUID, exact display name, or a workspace object.
#'   Omit it when `item` is a discovered object containing `workspaceId`.
#' @param item_type Optional Fabric item type when `item` is a GUID. A discovered
#'   item supplies this automatically.
#' @inheritParams fabric_job_run
#'
#' @return A list of `fabric_job_instance` records. Fabric usually retains at
#'   most 100 recently completed instances per item, plus active instances.
#'   Unknown future status and invocation values are returned unchanged.
#' @details
#' Reading history requires an item read permission. The returned records keep
#' an in-process reference to the supplied credential so they can be refreshed,
#' waited on, or cancelled. That credential is not retained when a record is
#' serialized.
#' @references
#' [List item job instances](https://learn.microsoft.com/en-us/rest/api/fabric/core/job-scheduler/list-item-job-instances)
#' @examples
#' \dontrun{
#' # Discover the Notebook whose run history you want to inspect
#' workspace <- fabric_workspaces()[[1L]]
#' notebook <- fabric_notebooks(workspace)[[1L]]
#'
#' # List runs, then refresh one returned job record
#' history <- fabric_job_instances(notebook)
#' history[[1]]$status
#' fabric_job_status(history[[1]])
#' }
#' @export
fabric_job_instances <- function(
  item,
  workspace = NULL,
  item_type = NULL,
  tenant_id = Sys.getenv("FABRICQUERYR_TENANT_ID"),
  client_id = Sys.getenv(
    "FABRICQUERYR_CLIENT_ID",
    unset = "04b07795-8ddb-461a-bbee-02f9e1bf7b46"
  ),
  token = NULL,
  auth_args = list(),
  api_base = .fabric_api_base
) {
  context <- .fabric_job_scheduler_context(
    item = item,
    workspace = workspace,
    item_type = item_type,
    job_type = NULL,
    tenant_id = tenant_id,
    client_id = client_id,
    token = token,
    auth_args = auth_args,
    api_base = api_base,
    use_workspace_endpoint = missing(api_base),
    require_job_type = FALSE
  )
  url <- paste0(
    context[["api_base"]],
    "/workspaces/",
    context[["workspace_id"]],
    "/items/",
    context[["item_id"]],
    "/jobs/instances"
  )
  records <- .httr2_collection(
    url,
    credential = context[["credential"]],
    audience = .fabric_audience[["fabric"]]
  )
  instances <- lapply(records, function(record) {
    .fabric_job_history_instance(record, context)
  })
  structure(instances, class = c("fabric_job_instance_list", "list"))
}

#' Build a Microsoft Fabric job schedule configuration
#'
#' Creates a validated configuration for [fabric_job_schedule_create()] or
#' [fabric_job_schedule_update()]. Fabric interprets the start, end and
#' recurrence times in the schedule's Windows time zone.
#'
#' @param type Schedule type: `"Cron"` for a minute interval, `"Daily"`,
#'   `"Weekly"`, or `"Monthly"`.
#' @param start_time,end_time A scalar `POSIXt` value or RFC 3339 string with an
#'   explicit `Z` or numeric offset. The configuration stores the corresponding
#'   local times in `time_zone`. Round or truncate fractional seconds before use.
#' @param time_zone Windows time-zone identifier for the schedule, such
#'   as `"UTC"`, `"W. Europe Standard Time"`, or
#'   `"Central Standard Time"`. Conversion uses the global Windows-to-IANA
#'   mapping from Unicode CLDR and the time zone database available to R.
#' @param interval For a `Cron` schedule, a whole-number interval in minutes
#'   from 1 through 5,270,400.
#' @param times For daily, weekly, and monthly schedules, one or more local clock
#'   times in 24-hour `"HH:MM"` form. The REST contract permits up to 100.
#' @param weekdays For a weekly schedule, one or more English weekday names.
#' @param recurrence For a monthly schedule, the whole-number month interval
#'   from 1 through 12.
#' @param day_of_month For a monthly schedule, a day from 1 through 31. Invalid
#'   dates in a particular month are skipped by Fabric. Supply this or the
#'   `week_index` and `weekday` pair.
#' @param week_index For an ordinal monthly schedule, one of `"First"` through
#'   `"Fifth"`.
#' @param weekday For an ordinal monthly schedule, one English weekday name.
#'
#' @return A named list using the Fabric `ScheduleConfig` JSON field names.
#' @details
#' A Cron schedule is Fabric's minute-interval schedule; this function does not
#' accept a cron expression because the REST API does not use one. Daylight
#' saving behavior is controlled by Fabric using `time_zone`, not by the R
#' process's local time zone. Arguments that do not belong to the selected
#' documented schedule type are rejected.
#'
#' Start and end times must occur exactly once in the schedule's time zone.
#' Fabric stores local times, so repeated or skipped times are rejected.
#' Check actual runs with [fabric_job_instances()] when scheduling across
#' daylight-saving transitions.
#' @references
#' [Create item schedule](https://learn.microsoft.com/en-us/rest/api/fabric/core/job-scheduler/create-item-schedule)
#'
#' [Windows default time zones](https://learn.microsoft.com/en-us/windows-hardware/manufacture/desktop/default-time-zones)
#' @examples
#' # Describe a schedule in the Windows time zone used by Fabric
#' daily <- fabric_job_schedule_config(
#'   "Daily",
#'   start_time = "2026-10-01T00:00:00Z",
#'   end_time = "2027-10-01T00:00:00Z",
#'   time_zone = "W. Europe Standard Time",
#'   times = c("08:30", "17:00")
#' )
#' @export
fabric_job_schedule_config <- function(
  type = "Cron",
  start_time,
  end_time,
  time_zone = "UTC",
  interval = NULL,
  times = NULL,
  weekdays = NULL,
  recurrence = NULL,
  day_of_month = NULL,
  week_index = NULL,
  weekday = NULL
) {
  type <- .fabric_schedule_match(type, .fabric_schedule_types, "type")
  supplied_type_arguments <- list(
    interval = interval,
    times = times,
    weekdays = weekdays,
    recurrence = recurrence,
    day_of_month = day_of_month,
    week_index = week_index,
    weekday = weekday
  )
  allowed_type_arguments <- switch(
    type,
    Cron = "interval",
    Daily = "times",
    Weekly = c("times", "weekdays"),
    Monthly = c(
      "times",
      "recurrence",
      "day_of_month",
      "week_index",
      "weekday"
    )
  )
  .fabric_schedule_reject_supplied(
    supplied_type_arguments,
    allowed_type_arguments,
    type
  )
  configuration <- list(
    startDateTime = .fabric_schedule_utc(start_time, "start_time"),
    endDateTime = .fabric_schedule_utc(end_time, "end_time"),
    localTimeZoneId = time_zone,
    type = type
  )

  if (identical(type, "Cron")) {
    .fabric_schedule_integer(interval, 1L, 5270400L, "interval")
    configuration[["interval"]] <- as.integer(interval)
  } else {
    configuration[["times"]] <- .fabric_schedule_times(times)
  }

  if (identical(type, "Weekly")) {
    configuration[["weekdays"]] <- .fabric_schedule_values(
      weekdays,
      .fabric_schedule_weekdays,
      "weekdays",
      multiple = TRUE
    )
  }

  if (identical(type, "Monthly")) {
    .fabric_schedule_integer(recurrence, 1L, 12L, "recurrence")
    configuration[["recurrence"]] <- as.integer(recurrence)
    if (!is.null(day_of_month)) {
      if (!is.null(week_index) || !is.null(weekday)) {
        .fabric_abort(
          "`day_of_month` cannot be combined with `week_index` or `weekday`"
        )
      }
      .fabric_schedule_integer(day_of_month, 1L, 31L, "day_of_month")
      configuration[["occurrence"]] <- list(
        occurrenceType = "DayOfMonth",
        dayOfMonth = as.integer(day_of_month)
      )
    } else {
      if (is.null(week_index) || is.null(weekday)) {
        .fabric_abort(
          "Monthly schedules need `day_of_month` or both `week_index` and `weekday`"
        )
      }
      configuration[["occurrence"]] <- list(
        occurrenceType = "OrdinalWeekday",
        weekIndex = .fabric_schedule_match(
          week_index,
          .fabric_schedule_week_indices,
          "week_index"
        ),
        weekday = .fabric_schedule_match(
          weekday,
          .fabric_schedule_weekdays,
          "weekday"
        )
      )
    }
  }

  .fabric_job_schedule_configuration(configuration, from_builder = TRUE)
}

#' Manage Microsoft Fabric item schedules
#'
#' List, create, update, or delete recurring schedules for a supported Fabric
#' item. Use [fabric_job_schedule_config()] to construct the four schedule types
#' in the current REST contract.
#'
#' Schedule deletion is not replayed after an ambiguous transport failure.
#' A 404 counts as success only if Fabric identifies the schedule as missing.
#'
#' @inheritParams fabric_job_instances
#' @param job_type Schedule job type. Notebooks default to `"RunNotebook"`,
#'   Spark job definitions to `"SparkJob"`, and data pipelines, Dataflows, and
#'   Data Build Tool Jobs to `"Execute"`.
#'   For a Dataflow publish schedule, set `job_type = "ApplyChanges"`
#'   explicitly. Lakehouses require an explicit value because they do not have
#'   a safe generic default; use `"RefreshMaterializedLakeViews"` for the
#'   materialized Lake View refresh route and supply its documented
#'   `execution_data`. Microsoft labels the Lakehouse materialized Lake View
#'   schedule API as Preview, for evaluation and development only, and does not
#'   recommend it for production use. Unknown item types retain the Core
#'   Scheduler's `"DefaultJob"` fallback. Supply an explicit value for another
#'   workload-specific schedule job type. When passing one of these item types
#'   as a GUID instead of a discovered item, also supply `item_type` or set the
#'   documented `job_type` explicitly.
#' @param configuration A value returned by
#'   [fabric_job_schedule_config()]. Advanced callers may pass a named list in
#'   the documented Fabric `ScheduleConfig` shape. In a plain list, start and
#'   end times are local to `localTimeZoneId` even with a trailing `Z`. Use
#'   [fabric_job_schedule_config()] to convert UTC instants to local times.
#'   Known types are validated. An unknown future `type` is passed through.
#' @param enabled Whether the schedule is enabled. Fabric can automatically
#'   disable schedules after repeated failures; updating one with
#'   `enabled = TRUE` explicitly restarts it.
#' @param execution_data Optional named list of static, workload-specific
#'   execution data. Its schema is defined by the item's job type. The package
#'   preserves it without assuming that all workloads share one schema.
#' @param schedule_id Schedule GUID, or a `fabric_job_schedule` record returned
#'   by a schedule function for the same workspace, item, and job type.
#' @param confirm Must be explicitly set to `TRUE` before a schedule is deleted.
#'
#' @return `fabric_job_schedules()` returns a list of `fabric_job_schedule`
#'   records. Create and update return one such record. Delete invisibly returns
#'   `TRUE`. Records expose normalized common fields and retain the complete
#'   service response in `raw`. If a local start or end time occurs twice or
#'   is skipped during a clock change, the corresponding UTC time is `NA`
#'   with a warning. The local time remains available in `configuration`.
#' @details
#' List operations need an item read permission. Create and update require item
#' execute and read-write permissions; delete requires item read-write
#' permission. The current service limit is 20 schedules per item.
#'
#' `fabric_job_schedule_update()` accepts partial R input for convenience, but
#' the Fabric PATCH contract requires `enabled` and a complete `configuration`.
#' When either is omitted, the function first reads the current schedule and
#' preserves the omitted value. Omitted `configuration` and omitted or `NULL`
#' `execution_data` are replayed from the original response JSON, retaining
#' numeric precision and empty objects or arrays; supply a named list to replace
#' either value. Decoded record fields use ordinary R JSON types and cannot
#' represent arbitrary decimals.
#'
#' The published REST response currently exposes `enabled` but no standard
#' auto-disable reason. `auto_disabled` is therefore `NA` unless Fabric returns
#' an explicit marker. The complete response stays available in `raw`.
#'
#' Semantic-model refresh schedules use the Power BI dataset schedule API, not
#' the Fabric Core Job Scheduler. These functions reject a discovered semantic
#' model unless `job_type` is supplied explicitly for a future or custom route.
#' @references
#' [Fabric Job Scheduler REST API](https://learn.microsoft.com/en-us/rest/api/fabric/core/job-scheduler/)
#'
#' [Update a semantic-model refresh schedule](https://learn.microsoft.com/en-us/rest/api/power-bi/datasets/update-refresh-schedule-in-group)
#'
#' [Schedule a Data Pipeline](https://learn.microsoft.com/en-us/rest/api/fabric/datapipeline/background-jobs/schedule-execute)
#'
#' [Schedule Dataflow Execute](https://learn.microsoft.com/en-us/rest/api/fabric/dataflow/background-jobs/schedule-execute)
#'
#' [Schedule Dataflow Apply Changes](https://learn.microsoft.com/en-us/rest/api/fabric/dataflow/background-jobs/schedule-apply-changes)
#'
#' [Schedule a Lakehouse materialized Lake View refresh](https://learn.microsoft.com/en-us/rest/api/fabric/lakehouse/background-jobs/create-refresh-materialized-lake-views-schedule)
#'
#' [Schedule a Data Build Tool Job](https://learn.microsoft.com/en-us/rest/api/fabric/databuildtooljob/background-jobs/schedule-data-build-tool-job)
#'
#' [Fabric Data Pipeline REST API capabilities](https://learn.microsoft.com/en-us/fabric/data-factory/pipeline-rest-api-capabilities)
#'
#' [Fabric job scheduler behavior](https://learn.microsoft.com/en-us/fabric/fundamentals/job-scheduler)
#' @examples
#' \dontrun{
#' # Choose a test notebook that you can run safely
#' notebook <- fabric_item("Test workspace", "Schedule test", type = "Notebook")
#'
#' # Inspect existing schedules before creating another one
#' existing <- fabric_job_schedules(notebook)
#'
#' # Start at noon UTC in two days, outside the local clock change
#' start <- as.POSIXct(Sys.Date() + 2, tz = "UTC") + 12 * 3600
#' configuration <- fabric_job_schedule_config(
#'   "Weekly",
#'   start_time = start,
#'   end_time = start + 28 * 86400,
#'   time_zone = "W. Europe Standard Time",
#'   times = "07:30",
#'   weekdays = c("Monday", "Thursday")
#' )
#'
#' # Review the schedule before enabling it. A past start can run the job immediately.
#' schedule <- fabric_job_schedule_create(notebook, configuration, enabled = FALSE)
#' schedule$configuration
#' fabric_job_schedule_delete(notebook, schedule, confirm = TRUE)
#' }
#' @export
fabric_job_schedules <- function(
  item,
  workspace = NULL,
  job_type = NULL,
  item_type = NULL,
  tenant_id = Sys.getenv("FABRICQUERYR_TENANT_ID"),
  client_id = Sys.getenv(
    "FABRICQUERYR_CLIENT_ID",
    unset = "04b07795-8ddb-461a-bbee-02f9e1bf7b46"
  ),
  token = NULL,
  auth_args = list(),
  api_base = .fabric_api_base
) {
  context <- .fabric_job_scheduler_context(
    item = item,
    workspace = workspace,
    item_type = item_type,
    job_type = job_type,
    tenant_id = tenant_id,
    client_id = client_id,
    token = token,
    auth_args = auth_args,
    api_base = api_base,
    use_workspace_endpoint = missing(api_base)
  )
  records <- .httr2_collection(
    .fabric_job_schedules_url(context),
    credential = context[["credential"]],
    audience = .fabric_audience[["fabric"]],
    bigint_as_char = TRUE
  )
  schedules <- lapply(records, .fabric_job_schedule_record, context = context)
  structure(schedules, class = c("fabric_job_schedule_list", "list"))
}

#' @rdname fabric_job_schedules
#' @export
fabric_job_schedule_create <- function(
  item,
  configuration,
  workspace = NULL,
  job_type = NULL,
  item_type = NULL,
  enabled = TRUE,
  execution_data = NULL,
  tenant_id = Sys.getenv("FABRICQUERYR_TENANT_ID"),
  client_id = Sys.getenv(
    "FABRICQUERYR_CLIENT_ID",
    unset = "04b07795-8ddb-461a-bbee-02f9e1bf7b46"
  ),
  token = NULL,
  auth_args = list(),
  api_base = .fabric_api_base
) {
  .fabric_schedule_flag(enabled, "enabled")
  configuration <- .fabric_job_schedule_configuration(configuration)
  if (!is.null(execution_data)) {
    execution_data <- .fabric_job_named_list(
      execution_data,
      "execution_data"
    )
  }
  context <- .fabric_job_scheduler_context(
    item = item,
    workspace = workspace,
    item_type = item_type,
    job_type = job_type,
    tenant_id = tenant_id,
    client_id = client_id,
    token = token,
    auth_args = auth_args,
    api_base = api_base,
    use_workspace_endpoint = missing(api_base)
  )
  payload <- list(enabled = enabled, configuration = configuration)
  if (!is.null(execution_data)) {
    payload[["executionData"]] <- execution_data
  }
  result <- .fabric_job_request(
    "POST",
    .fabric_job_schedules_url(context),
    context[["credential"]],
    payload = payload,
    idempotent = FALSE
  )
  .fabric_job_schedule_response(result, context, expected_status = 201L)
}

#' @rdname fabric_job_schedules
#' @export
fabric_job_schedule_update <- function(
  item,
  schedule_id,
  configuration = NULL,
  workspace = NULL,
  job_type = NULL,
  item_type = NULL,
  enabled = NULL,
  execution_data = NULL,
  tenant_id = Sys.getenv("FABRICQUERYR_TENANT_ID"),
  client_id = Sys.getenv(
    "FABRICQUERYR_CLIENT_ID",
    unset = "04b07795-8ddb-461a-bbee-02f9e1bf7b46"
  ),
  token = NULL,
  auth_args = list(),
  api_base = .fabric_api_base
) {
  configuration_supplied <- !missing(configuration) &&
    !is.null(configuration)
  execution_data_supplied <- !missing(execution_data) &&
    !is.null(execution_data)
  if (is.null(job_type) && inherits(schedule_id, "fabric_job_schedule")) {
    job_type <- schedule_id[["job_type"]]
  }
  context <- .fabric_job_scheduler_context(
    item = item,
    workspace = workspace,
    item_type = item_type,
    job_type = job_type,
    tenant_id = tenant_id,
    client_id = client_id,
    token = token,
    auth_args = auth_args,
    api_base = api_base,
    use_workspace_endpoint = missing(api_base)
  )
  id <- .fabric_job_schedule_id(schedule_id, context)
  current <- NULL
  if (!configuration_supplied || is.null(enabled) || !execution_data_supplied) {
    current <- .fabric_job_schedule_get(context, id)
  }
  # Fabric may return offset-free boundaries and list-backed JSON arrays, so
  # preserve the trusted service shape while validating caller input strictly
  configuration <- if (!configuration_supplied) {
    current[["configuration"]]
  } else {
    .fabric_job_schedule_configuration(configuration)
  }
  enabled <- enabled %||% current[["enabled"]]
  .fabric_schedule_flag(enabled, "enabled")
  if (!execution_data_supplied) {
    execution_data <- current[["execution_data"]]
  } else {
    execution_data <- .fabric_job_named_list(
      execution_data,
      "execution_data"
    )
  }
  payload <- list(enabled = enabled, configuration = configuration)
  if (!is.null(execution_data)) {
    payload[["executionData"]] <- execution_data
  }
  payload_json <- NULL
  preserved_json <- list()
  preserved_configuration <- attr(
    current,
    "fabric_configuration_json",
    exact = TRUE
  )
  if (!configuration_supplied && !is.null(preserved_configuration)) {
    preserved_json[["configuration"]] <- preserved_configuration
  }
  preserved_execution_data <- attr(
    current,
    "fabric_execution_data_json",
    exact = TRUE
  )
  if (!execution_data_supplied && !is.null(preserved_execution_data)) {
    preserved_json[["executionData"]] <- preserved_execution_data
  }
  if (length(preserved_json) > 0L) {
    # Resend the service's original subtrees, including exact numeric tokens,
    # empty objects, arrays and nulls. R decoding cannot represent every number.
    encoded_payload <- payload
    encoded_payload[names(preserved_json)] <- NULL
    encoded <- fabric_json_serialize(
      .fabric_job_preserve_json_arrays(encoded_payload, schedule = TRUE),
      auto_unbox = TRUE,
      null = "null",
      digits = 22
    )
    raw_members <- paste0(
      vapply(
        names(preserved_json),
        function(name) {
          as.character(jsonlite::toJSON(name, auto_unbox = TRUE))
        },
        character(1)
      ),
      ":",
      unlist(preserved_json, use.names = FALSE)
    )
    payload_json <- paste0(
      substr(encoded, 1L, nchar(encoded) - 1L),
      if (nchar(encoded) > 2L) "," else "",
      paste(raw_members, collapse = ","),
      "}"
    )
  }
  result <- .fabric_job_request(
    "PATCH",
    .fabric_job_schedule_url(context, id),
    context[["credential"]],
    payload = payload,
    payload_json = payload_json,
    idempotent = TRUE
  )
  .fabric_job_schedule_response(result, context, expected_status = 200L, expected_id = id)
}

#' @rdname fabric_job_schedules
#' @export
fabric_job_schedule_delete <- function(
  item,
  schedule_id,
  workspace = NULL,
  job_type = NULL,
  item_type = NULL,
  confirm = FALSE,
  tenant_id = Sys.getenv("FABRICQUERYR_TENANT_ID"),
  client_id = Sys.getenv(
    "FABRICQUERYR_CLIENT_ID",
    unset = "04b07795-8ddb-461a-bbee-02f9e1bf7b46"
  ),
  token = NULL,
  auth_args = list(),
  api_base = .fabric_api_base
) {
  if (!isTRUE(confirm) || length(confirm) != 1L) {
    .fabric_abort(
      "Set `confirm = TRUE` to delete this Fabric job schedule",
      class = "fabric_job_schedule_confirmation_error"
    )
  }
  if (is.null(job_type) && inherits(schedule_id, "fabric_job_schedule")) {
    job_type <- schedule_id[["job_type"]]
  }
  context <- .fabric_job_scheduler_context(
    item = item,
    workspace = workspace,
    item_type = item_type,
    job_type = job_type,
    tenant_id = tenant_id,
    client_id = client_id,
    token = token,
    auth_args = auth_args,
    api_base = api_base,
    use_workspace_endpoint = missing(api_base)
  )
  id <- .fabric_job_schedule_id(schedule_id, context)
  result <- .httr2_allow_absent(
    .fabric_job_request(
      "DELETE",
      .fabric_job_schedule_url(context, id),
      context[["credential"]],
      idempotent = FALSE,
      parse_json = FALSE
    ),
    c("ScheduleNotFound", "JobScheduleNotFound")
  )
  if (!is.null(result) && !result[["status_code"]] %in% c(200L, 204L)) {
    .fabric_abort(
      sprintf(
        "Fabric returned HTTP %d after schedule deletion",
        result[["status_code"]]
      ),
      class = c("fabric_job_schedule_protocol_error", "fabric_job_error")
    )
  }
  invisible(TRUE)
}

#' Print a Fabric job schedule
#'
#' @param x A `fabric_job_schedule` returned by a schedule function.
#' @param ... Reserved for the print method.
#' @return `x`, invisibly.
#' @export
print.fabric_job_schedule <- function(x, ...) {
  .fabric_print(
    "fabric_job_schedule",
    list(
      schedule = x[["id"]],
      type = x[["type"]] %||% "unknown",
      state = x[["state"]],
      `job type` = x[["job_type"]]
    )
  )
  invisible(x)
}

.fabric_job_scheduler_context <- function(
  item,
  workspace,
  item_type,
  job_type,
  tenant_id,
  client_id,
  token,
  auth_args,
  api_base,
  use_workspace_endpoint,
  require_job_type = TRUE
) {
  credential <- fabric_credential(
    tenant_id = tenant_id,
    client_id = client_id,
    token = token,
    auth_args = auth_args
  )
  base <- fabric_api_base(api_base)
  target <- .fabric_job_target(
    item,
    workspace,
    item_type,
    credential,
    base,
    use_workspace_endpoint = use_workspace_endpoint
  )
  schedule_job_type <- if (isTRUE(require_job_type)) {
    .fabric_job_schedule_type(target[["item_type"]], job_type)
  } else {
    job_type
  }
  if (!is.null(schedule_job_type)) {
    .fabric_job_path_segment(schedule_job_type, "job_type")
  }
  list(
    workspace_id = target[["workspace_id"]],
    item_id = target[["item_id"]],
    item_type = target[["item_type"]],
    job_type = schedule_job_type,
    route = .fabric_job_route_name(target[["item_type"]]),
    api_base = target[["api_base"]],
    credential = credential
  )
}

# Infer the documented schedule job type for known Fabric item workloads.
# Returns an explicit value unchanged and preserves DefaultJob for unknown types.
.fabric_job_schedule_type <- function(item_type, job_type) {
  if (!is.null(job_type)) {
    return(job_type)
  }

  normalized <- gsub("[^a-z0-9]", "", tolower(item_type %||% ""))
  if (identical(normalized, "semanticmodel")) {
    .fabric_abort(
      paste(
        "Semantic-model refresh schedules use the Power BI dataset API,",
        "not the Fabric Core Job Scheduler"
      ),
      class = "fabric_job_schedule_unsupported_item"
    )
  }
  if (identical(normalized, "lakehouse")) {
    .fabric_abort(
      c(
        "A Lakehouse schedule needs an explicit {.arg job_type}.",
        "i" = paste(
          "Use {.val RefreshMaterializedLakeViews} for a materialized",
          "Lake View refresh schedule."
        )
      ),
      .format = TRUE,
      class = "fabric_job_schedule_job_type_required"
    )
  }
  switch(
    normalized,
    notebook = "RunNotebook",
    sparkjobdefinition = "SparkJob",
    datapipeline = "Execute",
    pipeline = "Execute",
    dataflow = "Execute",
    databuildtooljob = "Execute",
    "DefaultJob"
  )
}

.fabric_job_route_name <- function(item_type) {
  normalized <- gsub("[^a-z0-9]", "", tolower(item_type %||% ""))
  if (identical(normalized, "notebook")) {
    "notebook"
  } else if (identical(normalized, "sparkjobdefinition")) {
    "spark_job_definition"
  } else {
    "core"
  }
}

.fabric_job_history_instance <- function(body, context) {
  .fabric_job_guid(body[["id"]], "job instance ID")
  job_type <- body[["jobType"]] %||% context[["job_type"]]
  credential_reference <- .fabric_job_credential_reference(context[["credential"]])
  handle <- structure(
    list(
      id = body[["id"]],
      workspace_id = context[["workspace_id"]],
      item_id = context[["item_id"]],
      item_type = context[["item_type"]],
      job_type = job_type,
      api_base = context[["api_base"]],
      route = context[["route"]],
      credential = credential_reference[["reference"]],
      .credential_key = credential_reference[["key"]]
    ),
    class = "fabric_job"
  )
  instance_context <- unclass(handle)
  instance_context[["job"]] <- handle
  .fabric_job_instance(
    body,
    instance_context,
    retry_after = NULL,
    visible = TRUE
  )
}

.fabric_job_schedules_url <- function(context) {
  paste0(
    context[["api_base"]],
    "/workspaces/",
    context[["workspace_id"]],
    "/items/",
    context[["item_id"]],
    "/jobs/",
    context[["job_type"]],
    "/schedules"
  )
}

.fabric_job_schedule_url <- function(context, schedule_id) {
  paste0(.fabric_job_schedules_url(context), "/", schedule_id)
}

.fabric_job_schedule_id <- function(schedule_id, context) {
  if (inherits(schedule_id, "fabric_job_schedule")) {
    .fabric_job_validate_owner(schedule_id, context)
    schedule_id <- schedule_id[["id"]]
  }
  .fabric_job_guid(schedule_id, "schedule ID")
  schedule_id
}

.fabric_job_schedule_get <- function(context, schedule_id) {
  result <- .fabric_job_request(
    "GET",
    .fabric_job_schedule_url(context, schedule_id),
    context[["credential"]],
    idempotent = TRUE
  )
  .fabric_job_schedule_response(result, context, expected_status = 200L, expected_id = schedule_id)
}

.fabric_job_schedule_response <- function(result, context, expected_status, expected_id = NULL) {
  if (
    !identical(result[["status_code"]], expected_status) || !is.list(result[["body"]])
  ) {
    .fabric_abort(
      sprintf(
        "Fabric returned an invalid schedule response (expected HTTP %d, received HTTP %d)",
        expected_status,
        result[["status_code"]]
      ),
      class = c("fabric_job_schedule_protocol_error", "fabric_job_error"),
      response = result[["body"]]
    )
  }
  id <- result[["body"]][["id"]]
  location <- result[["location"]]
  valid_id <- is.character(id) && length(id) == 1L && fabric_is_guid(id)
  matches_request <- is.null(expected_id) || identical(tolower(id), tolower(expected_id))
  matches_location <- is.null(location) || (
    identical(tolower(id), tolower(fabric_location_id(location, "schedules"))) &&
      !fabric_scope_conflict(fabric_route_scope(location), context)
  )
  if (!valid_id || !matches_request || !matches_location) {
    created <- identical(expected_status, 201L)
    .fabric_abort(
      if (created) {
        paste(
          "Fabric accepted the schedule but returned an inconsistent identity.",
          "Check schedules before retrying."
        )
      } else {
        "Fabric returned a different schedule ID or target than requested"
      },
      class = c("fabric_job_schedule_protocol_error", "fabric_job_error"),
      response = result[["body"]],
      accepted = created,
      location = location
    )
  }
  schedule <- .fabric_job_schedule_record(result[["body"]], context)
  if (!is.null(result[["body_json"]])) {
    attr(schedule, "fabric_configuration_json") <- .fabric_job_json_member(
      result[["body_json"]],
      "configuration"
    )
    attr(schedule, "fabric_execution_data_json") <- .fabric_job_json_member(
      result[["body_json"]],
      "executionData"
    )
  }
  schedule
}

# Extract a top-level member of validated JSON without decoding its numbers.
.fabric_job_json_member <- function(value, name) {
  if (!jsonlite::validate(value)) {
    .fabric_abort(
      "Fabric returned malformed schedule JSON",
      class = "fabric_job_schedule_protocol_error"
    )
  }
  pattern <- paste(
    .fabric_json_string_pattern, .fabric_json_number_pattern,
    'true|false|null|[{}\\[\\]:,]', sep = "|"
  )
  positions <- tryCatch(
    gregexpr(pattern, value, perl = TRUE)[[1L]],
    warning = .fabric_json_match_error
  )
  lengths <- attr(positions, "match.length")
  tokens <- regmatches(value, list(positions))[[1L]]
  depth <- 0L
  matches <- integer()
  for (index in seq_along(tokens)) {
    token <- tokens[[index]]
    if (
      depth == 1L &&
        startsWith(token, '"') &&
        index < length(tokens) &&
        identical(tokens[[index + 1L]], ":") &&
        identical(jsonlite::parse_json(token), name)
    ) {
      matches <- c(matches, index + 2L)
    }
    if (token %in% c("{", "[")) {
      depth <- depth + 1L
    }
    if (token %in% c("}", "]")) depth <- depth - 1L
  }
  if (!length(matches)) {
    return(NULL)
  }
  if (length(matches) != 1L) {
    .fabric_abort(
      "Fabric returned duplicate executionData fields",
      class = "fabric_job_schedule_protocol_error"
    )
  }
  start <- end <- matches[[1L]]
  if (tokens[[start]] %in% c("{", "[")) {
    depth <- 1L
    while (depth > 0L) {
      end <- end + 1L
      if (tokens[[end]] %in% c("{", "[")) {
        depth <- depth + 1L
      }
      if (tokens[[end]] %in% c("}", "]")) depth <- depth - 1L
    }
  }
  substr(value, positions[[start]], positions[[end]] + lengths[[end]] - 1L)
}

.fabric_job_schedule_record <- function(body, context) {
  .fabric_job_guid(body[["id"]], "schedule ID")
  .fabric_job_validate_response_owner(body, context, schedule = TRUE)
  .fabric_schedule_flag(body[["enabled"]], "schedule enabled")
  configuration <- body[["configuration"]]
  configuration_names <- names(configuration)
  if (
    !"configuration" %in% names(body) ||
      !is.list(configuration) ||
      !length(configuration) ||
      is.null(configuration_names) ||
      anyNA(configuration_names) ||
      !all(nzchar(configuration_names)) ||
      anyDuplicated(configuration_names) ||
      !is.character(configuration[["type"]]) ||
      length(configuration[["type"]]) != 1L ||
      is.na(configuration[["type"]]) ||
      !nzchar(configuration[["type"]])
  ) {
    .fabric_abort(
      paste0(
        "Fabric returned a schedule without a valid configuration object"
      ),
      class = c("fabric_job_schedule_protocol_error", "fabric_job_error"),
      response = body
    )
  }
  configuration <- .fabric_job_schedule_return_configuration(configuration)
  service_state <- body[["state"]] %||% body[["status"]]
  auto_disabled_marker <- body[["autoDisabled"]] %||% body[["isAutoDisabled"]]
  auto_disabled <- if (
    is.logical(auto_disabled_marker) &&
      length(auto_disabled_marker) == 1L &&
      !is.na(auto_disabled_marker)
  ) {
    auto_disabled_marker
  } else if (
    is.character(service_state) &&
      length(service_state) == 1L &&
      !is.na(service_state) &&
      gsub("[^a-z]", "", tolower(service_state)) == "autodisabled"
  ) {
    TRUE
  } else {
    NA
  }
  state <- if (isTRUE(auto_disabled)) {
    "AutoDisabled"
  } else if (isTRUE(body[["enabled"]])) {
    "Enabled"
  } else if (identical(body[["enabled"]], FALSE)) {
    "Disabled"
  } else {
    service_state %||% "Unknown"
  }
  structure(
    list(
      id = body[["id"]],
      workspace_id = context[["workspace_id"]],
      item_id = context[["item_id"]],
      item_type = context[["item_type"]],
      job_type = context[["job_type"]],
      enabled = body[["enabled"]],
      auto_disabled = auto_disabled,
      state = state,
      type = configuration[["type"]],
      start_time = .fabric_schedule_time(configuration[["startDateTime"]], configuration),
      end_time = .fabric_schedule_time(configuration[["endDateTime"]], configuration),
      time_zone_id = configuration[["localTimeZoneId"]],
      configuration = configuration,
      execution_data = body[["executionData"]],
      owner = body[["owner"]],
      created_time = .fabric_job_time(body[["createdDateTime"]]),
      raw = body
    ),
    class = "fabric_job_schedule"
  )
}

# Normalize only documented response fields; keep raw and future fields intact.
.fabric_job_schedule_return_configuration <- function(configuration) {
  if (!configuration[["type"]] %in% .fabric_schedule_types) {
    return(configuration)
  }
  for (field in c("times", "weekdays")) {
    value <- configuration[[field]]
    if (
      is.list(value) &&
        is.null(names(value)) &&
        length(value) &&
        all(vapply(
          value,
          function(x) {
            is.character(x) && length(x) == 1L && !is.na(x)
          },
          logical(1)
        ))
    ) {
      configuration[[field]] <- unlist(value, use.names = FALSE)
    }
  }
  # Fabric interprets even Z-suffixed response fields in localTimeZoneId.
  for (field in c("startDateTime", "endDateTime")) {
    value <- configuration[[field]]
    if (is.character(value) && length(value) == 1L && !is.na(value)) {
      configuration[[field]] <- sub("Z$", "", value)
    }
  }
  configuration
}

.fabric_job_schedule_configuration <- function(configuration, from_builder = FALSE) {
  if (inherits(configuration, "fabric_job_schedule_config")) {
    # Saved configurations from 1.0.x stored UTC instants with a trailing Z.
    from_builder <- TRUE
    class(configuration) <- NULL
  }
  .fabric_job_named_list(configuration, "configuration")
  .fabric_job_nonempty(configuration[["type"]], "configuration$type")
  type_index <- match(
    tolower(configuration[["type"]]),
    tolower(.fabric_schedule_types)
  )
  if (is.na(type_index)) {
    return(configuration)
  }
  configuration[["type"]] <- .fabric_schedule_types[[type_index]]
  if (!from_builder) {
    configuration <- .fabric_job_schedule_return_configuration(configuration)
  }
  schedule_fields <- c(
    "interval",
    "times",
    "weekdays",
    "recurrence",
    "occurrence"
  )
  allowed_schedule_fields <- switch(
    configuration[["type"]],
    Cron = "interval",
    Daily = "times",
    Weekly = c("times", "weekdays"),
    Monthly = c("times", "recurrence", "occurrence")
  )
  .fabric_schedule_reject_fields(
    configuration,
    schedule_fields,
    allowed_schedule_fields,
    paste0(configuration[["type"]], " schedule configuration")
  )
  required <- c("startDateTime", "endDateTime", "localTimeZoneId")
  missing_fields <- required[!required %in% names(configuration)]
  if (length(missing_fields)) {
    .fabric_abort(paste0(
      "Known schedule configurations are missing: ",
      paste(missing_fields, collapse = ", ")
    ))
  }
  zone <- .fabric_schedule_zone(configuration[["localTimeZoneId"]])
  fields <- c("startDateTime", "endDateTime")
  boundaries <- lapply(fields, function(field) {
    .fabric_schedule_boundary(
      configuration[[field]], paste0("configuration$", field), zone
    )
  })
  if (boundaries[[2L]] <= boundaries[[1L]]) {
    .fabric_abort("The schedule end time must be later than its start time")
  }
  configuration[fields] <- lapply(
    boundaries, format, format = "%Y-%m-%dT%H:%M:%S", tz = zone
  )

  if (identical(configuration[["type"]], "Cron")) {
    .fabric_schedule_integer(configuration[["interval"]], 1L, 5270400L, "interval")
    configuration[["interval"]] <- as.integer(configuration[["interval"]])
  } else {
    configuration[["times"]] <- .fabric_schedule_times(configuration[["times"]])
  }

  if (identical(configuration[["type"]], "Weekly")) {
    configuration[["weekdays"]] <- .fabric_schedule_values(
      configuration[["weekdays"]],
      .fabric_schedule_weekdays,
      "weekdays",
      multiple = TRUE
    )
  }

  if (identical(configuration[["type"]], "Monthly")) {
    .fabric_schedule_integer(configuration[["recurrence"]], 1L, 12L, "recurrence")
    configuration[["recurrence"]] <- as.integer(configuration[["recurrence"]])
    occurrence <- configuration[["occurrence"]]
    .fabric_job_named_list(occurrence, "configuration$occurrence")
    occurrence_type <- .fabric_schedule_match(
      occurrence[["occurrenceType"]],
      c("DayOfMonth", "OrdinalWeekday"),
      "configuration$occurrence$occurrenceType"
    )
    occurrence[["occurrenceType"]] <- occurrence_type
    if (identical(occurrence_type, "DayOfMonth")) {
      .fabric_schedule_reject_fields(
        occurrence,
        c("dayOfMonth", "weekIndex", "weekday"),
        "dayOfMonth",
        "DayOfMonth occurrence"
      )
      .fabric_schedule_integer(
        occurrence[["dayOfMonth"]],
        1L,
        31L,
        "configuration$occurrence$dayOfMonth"
      )
      occurrence[["dayOfMonth"]] <- as.integer(occurrence[["dayOfMonth"]])
    } else {
      .fabric_schedule_reject_fields(
        occurrence,
        c("dayOfMonth", "weekIndex", "weekday"),
        c("weekIndex", "weekday"),
        "OrdinalWeekday occurrence"
      )
      occurrence[["weekIndex"]] <- .fabric_schedule_match(
        occurrence[["weekIndex"]],
        .fabric_schedule_week_indices,
        "configuration$occurrence$weekIndex"
      )
      occurrence[["weekday"]] <- .fabric_schedule_match(
        occurrence[["weekday"]],
        .fabric_schedule_weekdays,
        "configuration$occurrence$weekday"
      )
    }
    configuration[["occurrence"]] <- occurrence
  }
  structure(configuration, class = c("fabric_job_schedule_config", "list"))
}

.fabric_schedule_reject_supplied <- function(arguments, allowed, type) {
  supplied <- names(arguments)[!vapply(arguments, is.null, logical(1))]
  incompatible <- setdiff(supplied, allowed)
  if (length(incompatible)) {
    .fabric_abort(
      paste0(
        type,
        " schedules do not use: ",
        paste0("`", incompatible, "`", collapse = ", ")
      ),
      class = "fabric_job_validation_error"
    )
  }
  invisible(TRUE)
}

.fabric_schedule_reject_fields <- function(
  value,
  known_fields,
  allowed_fields,
  label
) {
  incompatible <- intersect(
    setdiff(known_fields, allowed_fields),
    names(value)
  )
  if (length(incompatible)) {
    .fabric_abort(
      paste0(
        label,
        " contains incompatible fields: ",
        paste0("`", incompatible, "`", collapse = ", ")
      ),
      class = "fabric_job_validation_error"
    )
  }
  invisible(TRUE)
}

.fabric_schedule_zone <- function(id) {
  .fabric_job_nonempty(id, "configuration$localTimeZoneId")
  index <- match(tolower(id), tolower(names(.fabric_windows_zones)))
  zone <- unname(.fabric_windows_zones[index])
  if (is.na(zone) || !zone %in% OlsonNames()) {
    .fabric_abort(
      paste0("Cannot resolve Windows schedule time zone `", id, "` in R"),
      class = "fabric_job_validation_error"
    )
  }
  zone
}

# Fetched configurations contain local clock times. Older configurations
# with explicit offsets still describe instants.
.fabric_schedule_boundary <- function(value, name, zone) {
  pattern <- "%Y-%m-%dT%H:%M:%S"
  if (
    is.character(value) && length(value) == 1L && !is.na(value) &&
      grepl("^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}([.]0+)?$", value)
  ) {
    local <- sub("[.]0+$", "", value)
  } else {
    instant <- .fabric_job_time(.fabric_schedule_utc(value, name))
    local <- format(instant, pattern, tz = zone)
  }

  matches <- .fabric_schedule_instants(local, zone)
  if (length(matches) != 1L) {
    .fabric_abort(
      sprintf(
        "`%s` is %s in %s. Choose a time outside the clock change.",
        name, if (length(matches)) "ambiguous" else "nonexistent", zone
      ),
      class = "fabric_job_validation_error"
    )
  }
  matches
}

# Try offsets on both sides of a clock change. A direct local-time parse
# can silently choose one occurrence or skip a gap.
.fabric_schedule_instants <- function(local, zone) {
  pattern <- "%Y-%m-%dT%H:%M:%S"
  wall <- .fabric_job_time(local)
  probes <- wall + c(-86400, 0, 86400)
  clocks <- as.POSIXct(
    format(probes, pattern, tz = zone), format = pattern, tz = "UTC"
  )
  offsets <- unique(as.numeric(clocks) - as.numeric(probes))
  candidates <- wall - offsets
  candidates[format(candidates, pattern, tz = zone) == local]
}

.fabric_schedule_time <- function(value, configuration) {
  if (is.null(value) || !configuration[["type"]] %in% .fabric_schedule_types) {
    return(.fabric_job_time(value))
  }
  zone <- .fabric_schedule_zone(configuration[["localTimeZoneId"]])
  if (
    !is.character(value) || length(value) != 1L || is.na(value) ||
      !grepl("^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}([.][0-9]+)?$", value)
  ) {
    .fabric_abort(
      "Fabric returned a malformed schedule timestamp",
      class = "fabric_job_schedule_protocol_error"
    )
  }
  # Resolve the whole second first so fractional seconds don't affect the
  # comparison of wall-clock times on either side of the transition.
  local <- substr(value, 1L, 19L)
  matches <- tryCatch(
    .fabric_schedule_instants(local, zone),
    fabric_job_protocol_error = function(error) .fabric_abort(
      "Fabric returned an invalid local schedule time",
      class = "fabric_job_schedule_protocol_error",
      parent = error
    )
  )
  if (length(matches) != 1L) {
    .fabric_warn(
      sprintf(
        "Schedule time %s is %s in %s. Returning NA for the UTC time.",
        value, if (length(matches)) "ambiguous" else "nonexistent", zone
      ),
      class = "fabric_schedule_time_warning"
    )
    return(as.POSIXct(NA_character_, tz = "UTC"))
  }
  matches + as.numeric(paste0("0", substring(value, 20L)))
}

.fabric_schedule_utc <- function(value, name) {
  fractional_text <- is.character(value) &&
    length(value) == 1L &&
    !is.na(value) &&
    grepl("[.][0-9]*[1-9][0-9]*(Z|[+-][0-9]{2}:[0-9]{2})$", value)
  if (fractional_text) {
    .fabric_abort(sprintf(
      "`%s` must have whole-second precision; round or truncate explicitly before submission",
      name
    ))
  }
  if (inherits(value, "POSIXt")) {
    if (length(value) != 1L || is.na(value)) {
      .fabric_abort(sprintf("`%s` must be one non-missing date-time", name))
    }
    parsed <- as.POSIXct(value)
  } else if (
    is.character(value) &&
      length(value) == 1L &&
      !is.na(value) &&
      grepl("(Z|[+-][0-9]{2}:[0-9]{2})$", value)
  ) {
    parsed <- .fabric_job_time(value)
  } else {
    .fabric_abort(paste0(
      "`",
      name,
      "` must be a POSIX date-time or RFC 3339 string with an explicit offset"
    ))
  }
  if (is.na(parsed)) {
    .fabric_abort(sprintf("`%s` is not a valid date-time", name))
  }
  seconds <- as.numeric(parsed)
  if (!is.finite(seconds) || seconds != trunc(seconds)) {
    .fabric_abort(sprintf(
      "`%s` must have whole-second precision; round or truncate explicitly before submission",
      name
    ))
  }
  format(parsed, "%Y-%m-%dT%H:%M:%SZ", tz = "UTC")
}

.fabric_schedule_times <- function(times) {
  if (
    !is.character(times) ||
      !length(times) ||
      length(times) > 100L ||
      anyNA(times) ||
      !all(grepl("^(?:[01][0-9]|2[0-3]):[0-5][0-9]$", times))
  ) {
    .fabric_abort(
      "`times` must contain 1 to 100 unique clock times in HH:MM form"
    )
  }
  if (anyDuplicated(times)) {
    .fabric_abort("`times` must not contain duplicates")
  }
  unname(times)
}

.fabric_schedule_values <- function(value, choices, name, multiple) {
  if (
    !is.character(value) ||
      !length(value) ||
      anyNA(value) ||
      (!isTRUE(multiple) && length(value) != 1L)
  ) {
    .fabric_abort(sprintf("`%s` must contain valid schedule values", name))
  }
  index <- match(tolower(value), tolower(choices))
  if (anyNA(index) || anyDuplicated(index)) {
    .fabric_abort(sprintf(
      "`%s` must use unique values from: %s",
      name,
      paste(choices, collapse = ", ")
    ))
  }
  unname(choices[index])
}

.fabric_schedule_match <- function(value, choices, name) {
  .fabric_schedule_values(value, choices, name, multiple = FALSE)[[1L]]
}

.fabric_schedule_integer <- function(value, minimum, maximum, name) {
  if (
    !is.numeric(value) ||
      length(value) != 1L ||
      is.na(value) ||
      !is.finite(value) ||
      value != floor(value) ||
      value < minimum ||
      value > maximum
  ) {
    .fabric_abort(sprintf(
      "`%s` must be one whole number from %d through %d",
      name,
      minimum,
      maximum
    ))
  }
  invisible(value)
}

.fabric_schedule_flag <- function(value, name) {
  if (!is.logical(value) || length(value) != 1L || is.na(value)) {
    .fabric_abort(sprintf("`%s` must be TRUE or FALSE", name))
  }
  invisible(value)
}
