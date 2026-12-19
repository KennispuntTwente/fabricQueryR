test_that("queued-ingestion targets use discovered ingestion coordinates", {
  target <- kusto_resolve_ingestion_target(
    "https://ingest-cluster.kusto.fabric.microsoft.com/",
    "Telemetry DB",
    "Raw Events"
  )
  expect_equal(
    target[["url"]],
    "https://ingest-cluster.kusto.fabric.microsoft.com"
  )
  expect_equal(
    kusto_ingestion_url(target),
    paste0(
      "https://ingest-cluster.kusto.fabric.microsoft.com/",
      "v1/rest/ingestion/queued/Telemetry%20DB/Raw%20Events"
    )
  )
  expect_equal(
    kusto_ingestion_url(target, "operation;with/slash"),
    paste0(
      "https://ingest-cluster.kusto.fabric.microsoft.com/",
      "v1/rest/ingestion/queued/Telemetry%20DB/Raw%20Events/",
      "operation%3Bwith%2Fslash"
    )
  )

  discovered <- kusto_resolve_ingestion_target(
    list(
      id = "database-id",
      type = "KQLDatabase",
      displayName = "Events",
      ingestion_service_uri = paste0(
        "https://ingest-cluster.kusto.fabric.microsoft.com"
      )
    ),
    database = NULL,
    table = "Raw"
  )
  expect_equal(discovered[["database"]], "Events")

  expect_error(
    kusto_resolve_ingestion_target(
      list(type = "KQLDatabase", displayName = "Events"),
      NULL,
      "Raw"
    ),
    "cluster must be",
    fixed = TRUE
  )
  expect_equal(
    kusto_resolve_ingestion_target(
      "https://trusted.example",
      "Events",
      "Raw"
    )[["url"]],
    "https://trusted.example"
  )
  expect_error(
    kusto_resolve_ingestion_target(
      "https://ingest-cluster.kusto.fabric.microsoft.com/v1/rest/query",
      "Events",
      "Raw"
    ),
    "ingestion-service origin",
    fixed = TRUE
  )
})

test_that("source metadata validates URLs, GUIDs, sizes, and batch limits", {
  ids <- c(
    "11111111-1111-4111-8111-111111111111",
    "22222222-2222-4222-8222-222222222222"
  )
  records <- kusto_ingestion_sources(
    c(
      paste0(
        "https://onelake.dfs.fabric.microsoft.com/workspace/item/",
        "Files/a.csv;impersonate"
      ),
      paste0(
        "abfss://workspace@onelake.dfs.fabric.microsoft.com/",
        "item/Files/b.csv;impersonate"
      )
    ),
    source_ids = ids,
    raw_sizes = c(100, NA)
  )
  expect_equal(vapply(records, `[[`, character(1), "source_id"), ids)
  expect_equal(records[[1L]][["raw_size"]], 100)
  expect_null(records[[2L]][["raw_size"]])

  generated <- kusto_ingestion_sources(
    data.frame(
      url = "https://example.test/a.csv",
      rawSize = 12,
      stringsAsFactors = FALSE
    ),
    source_ids = NULL,
    raw_sizes = NULL
  )
  expect_true(fabric_is_guid(generated[[1L]][["source_id"]]))

  expect_error(
    kusto_ingestion_sources(
      rep("https://example.test/a.csv", 21L),
      NULL,
      NULL
    ),
    "limit of 20 blobs",
    fixed = TRUE
  )
  expect_error(
    kusto_ingestion_sources(
      c("https://example.test/a.csv", "https://example.test/b.csv"),
      rep(ids[[1L]], 2L),
      NULL
    ),
    "must be unique",
    fixed = TRUE
  )
  expect_error(
    kusto_ingestion_sources(
      "file:///tmp/a.csv",
      NULL,
      NULL
    ),
    "https:// or abfss://",
    fixed = TRUE
  )
  expect_error(
    kusto_ingestion_sources(
      "https://example.test/a.csv",
      NULL,
      .kusto_ingestion_max_size + 1
    ),
    "exceeds the 6 GB",
    fixed = TRUE
  )
  expect_error(
    kusto_ingestion_sources(
      c("https://example.test/a.csv", "https://example.test/b.csv"),
      NULL,
      c(.kusto_ingestion_max_size / 2 + 1, .kusto_ingestion_max_size / 2)
    ),
    "known raw_sizes exceed",
    fixed = TRUE
  )
  mixed_sources <- paste0(
    "https://example.test/",
    c("a.csv", "b.csv", "unknown.csv")
  )
  expect_error(
    kusto_ingestion_sources(
      mixed_sources,
      NULL,
      c(4 * 1024^3, 4 * 1024^3, NA)
    ),
    "known raw_sizes exceed",
    fixed = TRUE
  )
  expect_length(
    kusto_ingestion_sources(
      mixed_sources,
      NULL,
      c(3 * 1024^3, 3 * 1024^3, NA)
    ),
    3L
  )
  expect_error(
    kusto_ingestion_sources(
      list(list(
        url = "https://example.test/a.csv",
        source_id = ids[[1L]],
        sourceId = ids[[2L]]
      )),
      NULL,
      NULL
    ),
    "conflicting aliases",
    fixed = TRUE
  )
})

test_that("fabric_kql_ingest sends the documented tracked payload", {
  captured <- NULL
  httr2::local_mocked_responses(function(req) {
    captured <<- req
    kusto_ingestion_test_response(
      list(ingestionOperationId = "ingest_op_12345"),
      url = req[["url"]],
      headers = list("x-ms-request-id" = "service-request-id")
    )
  })

  source_id <- "11111111-1111-4111-8111-111111111111"
  handle <- fabric_kql_ingest(
    list(
      id = "database-id",
      type = "KQLDatabase",
      database_name = "Telemetry",
      ingestion_service_uri = paste0(
        "https://ingest-cluster.kusto.fabric.microsoft.com"
      )
    ),
    table = "Raw Events",
    sources = paste0(
      "https://account.blob.core.windows.net/container/events.csv;",
      "source-secret"
    ),
    format = "CSV",
    source_ids = source_id,
    raw_sizes = 1024,
    mapping = "EventsCsv",
    tags = "environment:test",
    ingest_if_not_exists = "events-2026-08-14",
    ignore_first_record = TRUE,
    skip_batching = FALSE,
    delete_after_download = FALSE,
    creation_time = as.Date("2026-08-14"),
    timestamp = as.POSIXct("2026-08-14 10:00:00", tz = "UTC"),
    validation_policy = list(
      ValidationOptions = 1L,
      ValidationImplications = 1L
    ),
    timeout = 17,
    token = "kusto-token"
  )

  expect_s3_class(handle, "fabric_kql_ingestion")
  expect_equal(handle[["id"]], "ingest_op_12345")
  expect_equal(handle[["request_id"]], "service-request-id")
  expect_equal(handle[["sources"]][["source_id"]], source_id)
  expect_false(grepl("source-secret", handle[["sources"]][["url"]], fixed = TRUE))
  expect_match(handle[["sources"]][["url"]], "<redacted>", fixed = TRUE)
  expect_equal(captured[["options"]][["timeout_ms"]], 17000)
  expect_equal(
    captured[["url"]],
    paste0(
      "https://ingest-cluster.kusto.fabric.microsoft.com/",
      "v1/rest/ingestion/queued/Telemetry/Raw%20Events"
    )
  )
  expect_null(captured[["headers"]][["x-ms-readonly"]])

  encoded <- jsonlite::toJSON(
    captured[["body"]][["data"]],
    auto_unbox = TRUE,
    digits = 22,
    null = "null"
  )
  payload <- jsonlite::fromJSON(encoded, simplifyVector = FALSE)
  expect_length(payload[["blobs"]], 1L)
  expect_equal(payload[["blobs"]][[1L]][["sourceId"]], source_id)
  expect_equal(payload[["blobs"]][[1L]][["rawSize"]], 1024L)
  expect_true(payload[["properties"]][["enableTracking"]])
  expect_equal(payload[["properties"]][["format"]], "csv")
  expect_equal(payload[["properties"]][["ingestionMappingReference"]], "EventsCsv")
  expect_equal(
    unlist(payload[["properties"]][["tags"]]),
    c("environment:test", "ingest-by:events-2026-08-14")
  )
  expect_equal(
    unlist(payload[["properties"]][["ingestIfNotExists"]]),
    "events-2026-08-14"
  )
  expect_true(payload[["properties"]][["ignoreFirstRecord"]])
  expect_identical(
    payload[["properties"]][["creationTime"]],
    "2026-08-14T00:00:00Z"
  )
  expect_match(payload[["properties"]][["validationPolicy"]], "ValidationOptions")
  expect_equal(payload[["timestamp"]], "2026-08-14T10:00:00.0000000Z")
})

test_that("named ingestion sources serialize as blob arrays", {
  requests <- list()
  httr2::local_mocked_responses(function(req) {
    requests[[length(requests) + 1L]] <<- req
    kusto_ingestion_test_response(
      list(ingestionOperationId = paste0("ingest_op_", length(requests))),
      url = req[["url"]]
    )
  })
  source_cases <- list(
    "https://example.test/one.csv",
    list(
      list(url = "https://example.test/one.csv"),
      list(url = "https://example.test/two.csv")
    ),
    c(part1 = "https://example.test/one.csv"),
    list(
      part1 = list(url = "https://example.test/one.csv"),
      part2 = list(url = "https://example.test/two.csv")
    )
  )

  for (sources in source_cases) {
    fabric_kql_ingest(
      "https://ingest-cluster.kusto.fabric.microsoft.com",
      table = "Raw",
      sources = sources,
      database = "Telemetry",
      format = "csv",
      token = "kusto-token"
    )
  }

  encoded <- vapply(
    requests,
    function(req) {
      jsonlite::toJSON(
        req[["body"]][["data"]],
        auto_unbox = TRUE,
        digits = 22,
        null = "null"
      )
    },
    character(1)
  )
  expect_match(encoded, '"blobs":\\[')
  lengths <- vapply(
    encoded,
    function(body) {
      length(jsonlite::fromJSON(body, simplifyVector = FALSE)[["blobs"]])
    },
    integer(1)
  )
  expect_identical(unname(lengths), c(1L, 2L, 1L, 2L))
})

test_that("KQL ingestion checks dates and offsets before creating tables or uploading files", {
  cluster <- "https://ingest-cluster.kusto.fabric.microsoft.com"
  local_mocked_bindings(.httr2_perform = function(...) stop("unexpected request"))
  for (value in c("2026-02-29", "2026-02-31T12:00:00Z", "2026-03-01T25:00:00Z")) {
    expect_error(
      fabric_kql_write_table(cluster, "Orders", data.frame(id = 1L), database = "Sales",
                             creation_time = value, create_if_missing = TRUE, token = "test"),
      "creation_time must use ISO 8601"
    )
  }
  for (value in c("2026-02-28", "2026-02-28T15:15:00+01:99", "2026-02-28T15:15:00+14:01")) {
    expect_error(
      fabric_kql_ingest(cluster, "Orders", "https://storage.test/orders.csv", database = "Sales",
                        format = "csv", timestamp = value, token = "test"),
      "timestamp must use ISO 8601"
    )
  }
  expect_identical(kusto_ingestion_datetime("2024-02-29", "creation_time", TRUE), "2024-02-29")
  time <- "2024-02-29T23:15:00.1234567-01:30"
  expect_identical(kusto_ingestion_datetime(time, "timestamp", FALSE), time)
})

test_that("ingestion status requires the whole timestamp and respects its offset", {
  expected <- as.POSIXct("2024-03-01 00:45:00", tz = "UTC")
  for (suffix in c("-01:30 ", "-0130")) {
    value <- paste0("2024-02-29T23:15:00", suffix)
    expect_equal(kusto_ingestion_response_time(value, "startTime"), expected)
  }
  for (suffix in c("Zjunk", "+01:00junk", "+01:99", "")) {
    expect_error(kusto_ingestion_response_time(paste0("2024-02-29T23:15:00", suffix), "startTime"),
                 class = "fabric_kql_ingestion_protocol_error")
  }
})

test_that("ingestion POSIXct metadata retains Kusto fractional ticks", {
  epoch <- 1767225600
  value <- structure(
    epoch + 2^-21,
    class = c("POSIXct", "POSIXt"),
    tzone = "UTC"
  )

  expect_identical(
    kusto_ingestion_datetime(value, "timestamp", allow_date = FALSE),
    "2026-01-01T00:00:00.0000005Z"
  )
  expect_identical(
    kusto_ingestion_datetime(
      as.POSIXct(1 - 2^-25, origin = "1970-01-01", tz = "UTC"),
      "creation_time",
      allow_date = TRUE
    ),
    "1970-01-01T00:00:01.0000000Z"
  )
})

test_that("fabric_kql_ingest adds tags only when requested", {
  requests <- list()
  httr2::local_mocked_responses(function(req) {
    requests[[length(requests) + 1L]] <<- req
    kusto_ingestion_test_response(
      list(ingestionOperationId = paste0("tag_operation_", length(requests))),
      url = req[["url"]]
    )
  })
  ingest <- function(...) {
    fabric_kql_ingest(
      "https://ingest-cluster.kusto.fabric.microsoft.com",
      table = "Raw",
      sources = "https://example.test/events.parquet",
      database = "Telemetry",
      format = "parquet",
      token = "kusto-token",
      ...
    )
  }

  ingest()
  ingest(tags = "environment:test")
  ingest(ingest_if_not_exists = "events-2026-08-14")

  properties <- lapply(requests, function(req) req[["body"]][["data"]][["properties"]])
  expect_false("tags" %in% names(properties[[1L]]))
  expect_false("ingestIfNotExists" %in% names(properties[[1L]]))
  expect_equal(as.character(properties[[2L]][["tags"]]), "environment:test")
  expect_false("ingestIfNotExists" %in% names(properties[[2L]]))
  expect_equal(
    as.character(properties[[3L]][["tags"]]),
    "ingest-by:events-2026-08-14"
  )
  expect_equal(
    as.character(properties[[3L]][["ingestIfNotExists"]]),
    "events-2026-08-14"
  )
})

test_that("fabric_kql_ingest omits a mapping reference for identity mapping", {
  captured <- NULL
  httr2::local_mocked_responses(function(req) {
    captured <<- req
    kusto_ingestion_test_response(
      list(ingestionOperationId = "identity_mapping_operation"),
      url = req[["url"]]
    )
  })

  fabric_kql_ingest(
    list(
      id = "database-id",
      type = "KQLDatabase",
      database_name = "Telemetry",
      ingestion_service_uri = "https://ingest-cluster.kusto.fabric.microsoft.com"
    ),
    table = "Events",
    sources = "https://example.test/events.parquet",
    format = "parquet",
    mapping = NULL,
    token = "kusto-token"
  )

  expect_false(
    "ingestionMappingReference" %in% names(captured[["body"]][["data"]][["properties"]])
  )
})

test_that("fabric_kql_ingest rejects shared keys for multiple sources", {
  expect_snapshot(
    error = TRUE,
    fabric_kql_ingest(
      "https://ingest-cluster.kusto.fabric.microsoft.com",
      table = "Raw",
      sources = c(
        "https://example.test/a.parquet",
        "https://example.test/b.parquet"
      ),
      database = "Telemetry",
      format = "parquet",
      ingest_if_not_exists = "batch-1",
      token = "test-token"
    )
  )
})

test_that("submission failures are not replayed after throttling", {
  calls <- 0L
  httr2::local_mocked_responses(function(req) {
    calls <<- calls + 1L
    kusto_ingestion_test_response(
      list(error = list(code = "TooManyRequests", message = "slow down")),
      status = 429L,
      url = req[["url"]],
      headers = list("retry-after" = "30")
    )
  })

  error <- tryCatch(
    fabric_kql_ingest(
      "https://ingest-cluster.kusto.fabric.microsoft.com",
      table = "Raw",
      sources = "https://example.test/a.csv",
      database = "Telemetry",
      format = "csv",
      token = "token"
    ),
    error = identity
  )
  expect_s3_class(error, "fabric_kql_ingestion_submission_error")
  expect_equal(error[["status"]], 429L)
  expect_equal(calls, 1L)
  expect_match(conditionMessage(error), "not replayed", fixed = TRUE)
})

test_that("queued ingestion counts token acquisition against its deadline", {
  started <- as.POSIXct("2026-08-24 12:00:00", tz = "UTC")
  now <- started
  token_calls <- 0L
  requests <- 0L
  credential <- fabric_credential(token = function(...) {
    token_calls <<- token_calls + 1L
    now <<- now + 6
    "token"
  })
  local_mocked_bindings(
    req_perform = function(req, path = NULL) {
      requests <<- requests + 1L
      kusto_ingestion_test_response(
        list(ingestionOperationId = "must-not-submit"),
        url = req[["url"]]
      )
    },
    .package = "httr2"
  )

  error <- rlang::catch_cnd(kusto_ingestion_submit(
    target = list(
      url = "https://ingest-cluster.kusto.fabric.microsoft.com",
      database = "Telemetry",
      table = "Raw"
    ),
    body = list(blobs = I(list()), properties = list(enableTracking = TRUE)),
    credential = credential,
    timeout = 10,
    deadline = started + 5,
    .now = function() now
  ))

  expect_s3_class(error, "fabric_kql_ingestion_submission_error")
  expect_s3_class(error[["parent"]], "fabric_http_deadline_error")
  expect_identical(token_calls, 1L)
  expect_identical(requests, 0L)
  expect_identical(now, started + 6)
})

test_that("submission permission failures retain HTTP diagnostics", {
  httr2::local_mocked_responses(function(req) {
    kusto_ingestion_test_response(
      list(
        error = list(
          code = "Forbidden",
          message = "Principal needs Table Ingestor permission"
        )
      ),
      status = 403L,
      url = req[["url"]],
      headers = list("x-ms-request-id" = "permission-request-id")
    )
  })
  error <- tryCatch(
    fabric_kql_ingest(
      "https://ingest-cluster.kusto.fabric.microsoft.com",
      table = "Raw",
      sources = "https://example.test/a.csv",
      database = "Telemetry",
      format = "csv",
      token = "underprivileged-token"
    ),
    error = identity
  )
  expect_s3_class(error, "fabric_kql_ingestion_submission_error")
  expect_equal(error[["status"]], 403L)
  expect_equal(
    error[["response_metadata"]][["body"]][["error"]][["code"]],
    "Forbidden"
  )
})

test_that("ingestion submission errors redact storage credentials", {
  secrets <- c("BARE_ACCOUNT_KEY_123", "SAS_SIGNATURE_456")
  locations <- c(
    paste0("https://account.blob.core.windows.net/c/a.csv;", secrets[[1L]]),
    paste0(
      "https://account.blob.core.windows.net/c/b.csv?sv=1&sig=",
      secrets[[2L]]
    )
  )
  httr2::local_mocked_responses(function(req) {
    kusto_ingestion_test_response(
      list(error = list(code = "BadRequest", message = paste(locations))),
      status = 400L,
      url = req[["url"]]
    )
  })

  error <- tryCatch(
    fabric_kql_ingest(
      "https://ingest-cluster.kusto.fabric.microsoft.com",
      table = "Raw",
      sources = locations,
      database = "Telemetry",
      format = "csv",
      token = "token"
    ),
    error = identity
  )

  exposed <- c(
    conditionMessage(error),
    conditionMessage(error[["parent"]]),
    jsonlite::toJSON(error[["response_metadata"]], auto_unbox = TRUE),
    rawToChar(serialize(error, NULL, ascii = TRUE))
  )
  expect_s3_class(error, "fabric_kql_ingestion_submission_error")
  exposed_secret <- vapply(
    secrets,
    function(secret) any(grepl(secret, exposed, fixed = TRUE)),
    logical(1)
  )
  expect_false(any(exposed_secret))
  expect_match(paste(exposed, collapse = " "), "<redacted>", fixed = TRUE)
})

test_that("ingestion status redacts every storage credential suffix", {
  secret_urls <- c(
    "https://account.blob.core.windows.net/c/a.csv;bare-account-key",
    paste0(
      "https://account.blob.core.windows.net/c/b.csv?",
      "sv=1&sig=sas-secret"
    ),
    "https://account.blob.core.windows.net/c/c.csv;sharedkey=shared-secret",
    "https://account.blob.core.windows.net/c/d.csv;token=bearer-secret",
    "https://account.blob.core.windows.net/c/e.csv;managed_identity=client-id",
    paste0(
      "abfss://workspace@onelake.dfs.fabric.microsoft.com/",
      "item/Files/f.csv;impersonate"
    )
  )
  source_ids <- sprintf("11111111-1111-4111-8111-%012d", seq_along(secret_urls))
  response <- kusto_ingestion_test_status(
    failed = length(secret_urls),
    details = lapply(seq_along(secret_urls), function(index) {
      list(
        sourceId = source_ids[[index]],
        url = secret_urls[[index]],
        status = "Failed",
        details = paste("Failed to load", secret_urls[[index]]),
        startTime = "2026-08-14T10:00:00Z",
        lastUpdated = "2026-08-14T10:01:00Z"
      )
    })
  )
  captured <- NULL
  audiences <- character()
  httr2::local_mocked_responses(function(req) {
    captured <<- req
    kusto_ingestion_test_response(
      response,
      url = req[["url"]],
      headers = list("x-ms-request-id" = "status-request-id")
    )
  })

  status <- fabric_kql_ingestion_status(
    "operation;123",
    error_on_failure = FALSE,
    cluster = "https://ingest-cluster.kusto.fabric.microsoft.com",
    database = "Telemetry",
    table = "Raw",
    token = function(audience, force_refresh = FALSE) {
      audiences <<- c(audiences, audience)
      "token"
    }
  )

  expect_s3_class(status, "fabric_kql_ingestion_status")
  expect_equal(status[["state"]], "Failed")
  expect_true(status[["complete"]])
  expect_equal(status[["failed"]], length(secret_urls))
  expect_s3_class(status[["start_time"]], "POSIXct")
  expect_equal(status[["details"]][["source_id"]], source_ids)
  displayed <- paste(status[["details"]][["url"]], status[["details"]][["message"]], collapse = " ")
  raw <- jsonlite::toJSON(status[["raw"]], auto_unbox = TRUE)
  secrets <- c(
    "bare-account-key",
    "sas-secret",
    "shared-secret",
    "bearer-secret",
    "client-id",
    "impersonate"
  )
  expect_false(any(vapply(secrets, grepl, logical(1), displayed, fixed = TRUE)))
  expect_false(any(vapply(secrets, grepl, logical(1), raw, fixed = TRUE)))
  expect_true(all(grepl("<redacted>", status[["details"]][["url"]], fixed = TRUE)))
  expect_true(all(grepl("<redacted>", status[["details"]][["message"]], fixed = TRUE)))
  expect_equal(status[["request_id"]], "status-request-id")
  expect_equal(audiences, "https://api.kusto.windows.net/.default")
  # libcurl versions differ in whether semicolons in paths stay escaped.
  parsed_url <- httr2::url_parse(captured[["url"]])
  expect_equal(
    parsed_url[["path"]],
    "/v1/rest/ingestion/queued/Telemetry/Raw/operation;123"
  )
  expect_equal(parsed_url[["query"]][["details"]], "true")
})

test_that("raw operation status can be polled and resumed after serialization", {
  calls <- 0L
  urls <- character()
  httr2::local_mocked_responses(function(req) {
    calls <<- calls + 1L
    urls <<- c(urls, req[["url"]])
    kusto_ingestion_test_response(
      if (calls <= 3L) {
        kusto_ingestion_test_status(in_progress = 1L)
      } else {
        kusto_ingestion_test_status(succeeded = 1L)
      },
      url = req[["url"]]
    )
  })
  status <- fabric_kql_ingestion_status(
    "operation;resume",
    cluster = "https://ingest-cluster.kusto.fabric.microsoft.com",
    database = "Telemetry",
    table = "Raw",
    token = "original-secret-token"
  )
  expect_identical(status[["expected"]], NA_integer_)
  status <- fabric_kql_ingestion_status(status)
  saved <- serialize(status, NULL, ascii = TRUE)
  expect_identical(grepl("original-secret-token", rawToChar(saved)), FALSE)
  resumed <- fabric_kql_ingestion_status(
    unserialize(saved),
    token = "replacement-secret-token"
  )
  result <- fabric_kql_ingestion_status(resumed, wait = TRUE)
  expect_identical(result[["state"]], "Succeeded")
  expect_identical(result[["expected"]], NA_integer_)
  expect_identical(calls, 4L)
  expect_equal(
    vapply(
      urls,
      \(url) httr2::url_parse(url)[["path"]],
      character(1),
      USE.NAMES = FALSE
    ),
    rep("/v1/rest/ingestion/queued/Telemetry/Raw/operation;resume", 4L)
  )
})

test_that("ingestion status permits a missing last-updated timestamp", {
  response <- kusto_ingestion_test_status(in_progress = 1L)
  response[["lastUpdated"]] <- NULL
  httr2::local_mocked_responses(list(
    kusto_ingestion_test_response(response)
  ))

  status <- fabric_kql_ingestion_status(
    "operation;pending",
    cluster = "https://ingest-cluster.kusto.fabric.microsoft.com",
    database = "Telemetry",
    table = "Raw",
    details = FALSE,
    token = "test-token"
  )

  expect_equal(status[["state"]], "InProgress")
  expect_false(status[["complete"]])
  expect_true(is.na(status[["last_updated"]]))
  expect_s3_class(status[["last_updated"]], "POSIXct")
})

test_that("waiting exposes partial batch and mapping failures", {
  active <- kusto_ingestion_test_status(
    succeeded = 1L,
    in_progress = 1L,
    details = list(
      list(
        sourceId = "11111111-1111-4111-8111-111111111111",
        url = "https://example.test/a.csv",
        status = "Succeeded",
        startTime = "2026-08-14T10:00:00Z",
        lastUpdated = "2026-08-14T10:00:30Z"
      ),
      list(
        sourceId = "22222222-2222-4222-8222-222222222222",
        url = "https://example.test/b.csv",
        status = "InProgress",
        startTime = "2026-08-14T10:00:00Z",
        lastUpdated = "2026-08-14T10:00:30Z"
      )
    )
  )
  partial <- kusto_ingestion_test_status(
    succeeded = 1L,
    failed = 1L,
    details = list(
      active[["details"]][[1L]],
      list(
        sourceId = "22222222-2222-4222-8222-222222222222",
        url = "https://example.test/b.csv",
        status = "Failed",
        startTime = "2026-08-14T10:00:00Z",
        lastUpdated = "2026-08-14T10:01:00Z",
        errorCode = "BadRequest_MissingMappingFailure",
        failureStatus = "Permanent",
        details = "Mapping not found"
      )
    )
  )
  calls <- 0L
  httr2::local_mocked_responses(function(req) {
    calls <<- calls + 1L
    kusto_ingestion_test_response(
      if (calls == 1L) active else partial,
      url = req[["url"]]
    )
  })
  result <- fabric_kql_ingestion_status(
    "ingest_op_partial",
    cluster = "https://ingest-cluster.kusto.fabric.microsoft.com",
    database = "Telemetry",
    table = "Raw",
    wait = TRUE,
    poll_interval = 0.1,
    error_on_failure = FALSE,
    token = "token",
    .sleep = function(seconds) NULL
  )
  expect_equal(calls, 2L)
  expect_equal(result[["state"]], "PartiallySucceeded")
  expect_true(result[["complete"]])
  expect_equal(result[["failed"]], 1)
  expect_equal(
    result[["details"]][["error_code"]][[2L]],
    "BadRequest_MissingMappingFailure"
  )
  expect_equal(result[["details"]][["failure_status"]][[2L]], "Permanent")

  httr2::local_mocked_responses(list(
    kusto_ingestion_test_response(partial)
  ))
  error <- tryCatch(
    fabric_kql_ingestion_status(
      "ingest_op_partial",
      cluster = "https://ingest-cluster.kusto.fabric.microsoft.com",
      database = "Telemetry",
      table = "Raw",
      token = "token"
    ),
    error = identity
  )
  expect_s3_class(error, "fabric_kql_ingestion_partial_failure")
  expect_equal(error[["last_status"]][["state"]], "PartiallySucceeded")
  expect_match(conditionMessage(error), "Mapping not found", fixed = TRUE)
})

test_that("duplicate prevention failures remain actionable", {
  duplicate <- kusto_ingestion_test_status(
    failed = 1L,
    details = list(list(
      sourceId = "11111111-1111-4111-8111-111111111111",
      url = "https://example.test/a.csv",
      status = "Failed",
      startTime = "2026-08-14T10:00:00Z",
      lastUpdated = "2026-08-14T10:01:00Z",
      errorCode = "DataAlreadyExists",
      failureStatus = "Permanent",
      details = "An extent with ingest-by:batch-1 already exists"
    ))
  )
  httr2::local_mocked_responses(list(
    kusto_ingestion_test_response(duplicate)
  ))
  result <- fabric_kql_ingestion_status(
    "ingest_op_duplicate",
    cluster = "https://ingest-cluster.kusto.fabric.microsoft.com",
    database = "Telemetry",
    table = "Raw",
    error_on_failure = FALSE,
    token = "token"
  )
  expect_equal(result[["state"]], "Failed")
  expect_equal(result[["details"]][["error_code"]], "DataAlreadyExists")
  expect_match(result[["details"]][["message"]], "ingest-by:batch-1", fixed = TRUE)
})

test_that("status GET retries throttling and respects retry hints", {
  calls <- 0L
  httr2::local_mocked_responses(function(req) {
    calls <<- calls + 1L
    if (calls == 1L) {
      return(kusto_ingestion_test_response(
        list(error = list(code = "TooManyRequests")),
        status = 429L,
        url = req[["url"]],
        headers = list("retry-after" = "0")
      ))
    }
    kusto_ingestion_test_response(
      kusto_ingestion_test_status(succeeded = 1L),
      url = req[["url"]]
    )
  })
  result <- fabric_kql_ingestion_status(
    "ingest_op_throttled",
    cluster = "https://ingest-cluster.kusto.fabric.microsoft.com",
    database = "Telemetry",
    table = "Raw",
    details = FALSE,
    token = "token"
  )
  expect_equal(result[["state"]], "Succeeded")
  expect_equal(calls, 2L)
})

test_that("wait timeout is distinct from the running service operation", {
  httr2::local_mocked_responses(function(req) {
    kusto_ingestion_test_response(
      kusto_ingestion_test_status(in_progress = 1L),
      url = req[["url"]]
    )
  })
  started <- Sys.time()
  clock_calls <- 0L
  clock <- function() {
    clock_calls <<- clock_calls + 1L
    started + if (clock_calls >= 4L) 1 else 0
  }
  error <- tryCatch(
    fabric_kql_ingestion_status(
      "ingest_op_running",
      cluster = "https://ingest-cluster.kusto.fabric.microsoft.com",
      database = "Telemetry",
      table = "Raw",
      wait = TRUE,
      timeout = 0.5,
      poll_interval = 0.1,
      token = "token",
      .sleep = function(seconds) NULL,
      .now = clock
    ),
    error = identity
  )
  expect_s3_class(error, "fabric_kql_ingestion_timeout")
  expect_equal(error[["last_status"]][["state"]], "InProgress")
  expect_match(conditionMessage(error), "may still be running", fixed = TRUE)
})

test_that("ingestion counts must cover the reported source statuses", {
  context <- list(id = "operation", expected_count = 2L)
  status <- function(...) {
    details <- lapply(list(...), function(status) list(status = status))
    payload <- kusto_ingestion_test_status(succeeded = 2L, details = details)
    kusto_ingestion_status_record(payload, context)
  }
  expect_true(status("Succeeded")[["complete"]])
  expect_true(status("Succeeded", "succeeded")[["complete"]])
  for (conflict in c("Failed", "canceled", "InProgress")) {
    expect_error(status("Succeeded", conflict), class = "fabric_kql_ingestion_protocol_error")
  }
  expect_error(
    status("Succeeded", "Succeeded", "Succeeded"),
    class = "fabric_kql_ingestion_protocol_error"
  )
})

test_that("KQL file details use each submitted source at most once", {
  a <- "https://example.test/data/A.csv"
  b <- "https://example.test/data/B.csv"
  ids <- c("aaaaaaaa-1111-4111-8111-111111111111", "bbbbbbbb-1111-4111-8111-111111111111")
  check <- function(..., urls = c(a, b)) {
    sources <- tibble::tibble(source_id = ids, url = urls)
    kusto_ingestion_status_record(
      kusto_ingestion_test_status(succeeded = 2L, details = list(...)),
      list(id = "operation", expected_count = 2L, ingestion = list(sources = sources))
    )
  }
  file <- function(url, id = NULL) list(status = "Succeeded", url = url, sourceId = id)
  expect_true(check(file(a))[["complete"]])
  expect_true(check(file(b), file(NULL, ids[1]))[["complete"]])
  expect_true(check(file(a), file(a), urls = c(a, a))[["complete"]])
  expect_true(check(
    file("https://ACCOUNT.blob.core.windows.net/data/a%20b.csv?sv=1"),
    urls = c("abfss://data@account.dfs.core.windows.net/a%20b.csv;<redacted>", b)
  )[["complete"]])
  expect_error(check(file(a), file(a)), class = "fabric_kql_ingestion_protocol_error")
  expect_error(check(file(a), file(NULL, ids[1])), class = "fabric_kql_ingestion_protocol_error")
  expect_error(check(file(b, ids[1])), class = "fabric_kql_ingestion_protocol_error")
  expect_error(check(file(tolower(b))), class = "fabric_kql_ingestion_protocol_error")
  for (url in c("other.csv", "", "http://example.test/data/A.csv", "https://example.test")) {
    expect_error(check(file(url)), class = "fabric_kql_ingestion_protocol_error")
    expect_error(check(file(url, ids[1])), class = "fabric_kql_ingestion_protocol_error")
  }
  expect_error(check(file(NULL)), class = "fabric_kql_ingestion_protocol_error")
  expect_error(check(file(a), urls = c("invalid", b)), class = "fabric_kql_ingestion_protocol_error")
})

test_that("KQL ingestion checks each reported result before confirming success", {
  id <- "aaaaaaaa-1111-4111-8111-111111111111"
  other <- "bbbbbbbb-1111-4111-8111-111111111111"
  context <- list(
    id = "operation", expected_count = 2L,
    ingestion = list(sources = tibble::tibble(source_id = c(id, other)))
  )
  check <- function(...) {
    payload <- kusto_ingestion_test_status(succeeded = 2L, details = list(...))
    kusto_ingestion_status_record(payload, context)
  }
  ok <- list(sourceId = toupper(id), status = "succeeded", errorCode = "", failureStatus = NULL)
  expect_true(check(ok)[["complete"]])
  expect_true(check(ok, list(sourceId = other, status = "Succeeded"))[["complete"]])
  expect_error(check(ok, ok), class = "fabric_kql_ingestion_protocol_error")
  for (bad in list(
    list(sourceId = id),
    list(status = "Rejected"),
    list(status = "Succeeded", failureStatus = "Permanent"),
    list(status = "Succeeded", errorCode = "BadRequest_MissingMappingFailure"),
    list(status = "Succeeded", sourceId = "cccccccc-1111-4111-8111-111111111111")
  )) {
    expect_error(check(bad), class = "fabric_kql_ingestion_protocol_error")
  }
})

test_that("malformed preview status responses raise protocol errors", {
  target <- list(
    url = "https://ingest-cluster.kusto.fabric.microsoft.com",
    database = "Telemetry",
    table = "Raw"
  )
  context <- list(
    id = "operation",
    target = target,
    expected_count = NA_integer_,
    ingestion = NULL
  )
  expect_error(
    kusto_ingestion_status_record(
      list(startTime = "2026-08-14T10:00:00Z"),
      context
    ),
    class = "fabric_kql_ingestion_protocol_error"
  )
  for (count in list(-1L, 0.5, Inf, NA_real_, TRUE, FALSE, list(1L), "1")) {
    malformed <- kusto_ingestion_test_status(succeeded = count)
    expect_error(
      kusto_ingestion_status_record(malformed, context),
      "invalid count",
      class = "fabric_kql_ingestion_protocol_error"
    )
  }
  malformed <- kusto_ingestion_test_status(succeeded = 1L)
  names(malformed)[names(malformed) == "status"] <- "statusSummary"
  expect_error(
    kusto_ingestion_status_record(malformed, context),
    "no status object",
    class = "fabric_kql_ingestion_protocol_error"
  )
  unknown <- kusto_ingestion_test_status(succeeded = 1L)
  unknown[["status"]][["Queued"]] <- 1L
  error <- rlang::catch_cnd(kusto_ingestion_status_record(unknown, context))
  expect_s3_class(error, "fabric_kql_ingestion_protocol_error")
  expect_match(conditionMessage(error), "unknown nonzero category")

  duplicate <- kusto_ingestion_test_status(succeeded = 1L)
  duplicate[["status"]][["succeeded"]] <- 0L
  error <- rlang::catch_cnd(kusto_ingestion_status_record(duplicate, context))
  expect_s3_class(error, "fabric_kql_ingestion_protocol_error")
  expect_match(conditionMessage(error), "unique non-empty names")

  too_many <- kusto_ingestion_test_status(succeeded = 2L)
  expected_context <- context
  expected_context[["expected_count"]] <- 1L
  error <- rlang::catch_cnd(kusto_ingestion_status_record(
    too_many,
    expected_context
  ))
  expect_s3_class(error, "fabric_kql_ingestion_protocol_error")
  expect_match(conditionMessage(error), "exceed the submitted blob count")

  incomplete <- kusto_ingestion_test_status(succeeded = 1L)
  expected_context[["expected_count"]] <- 2L
  status <- kusto_ingestion_status_record(incomplete, expected_context)
  expect_false(status[["complete"]])
  expect_identical(status[["state"]], "InProgress")

  future_zero <- kusto_ingestion_test_status(succeeded = 1L)
  future_zero[["status"]][["FutureState"]] <- 0L
  status <- kusto_ingestion_status_record(future_zero, context)
  expect_true(status[["complete"]])
  expect_identical(status[["counts"]][["FutureState"]], 0)

  missing_details <- kusto_ingestion_test_status(succeeded = 1L)
  missing_details[["details"]] <- NULL
  expect_error(
    kusto_ingestion_status_record(
      missing_details,
      context,
      details_requested = TRUE
    ),
    "omitted ingestion details",
    fixed = TRUE
  )
})

test_that("ingestion property validation fails before authentication", {
  expect_error(
    fabric_kql_ingest(
      "https://ingest-cluster.kusto.fabric.microsoft.com",
      "Raw",
      "https://example.test/a.csv",
      database = "Telemetry",
      format = "delta",
      token = function(...) stop("must not authenticate")
    ),
    "format must be one of",
    fixed = TRUE
  )
  expect_error(
    fabric_kql_ingest(
      "https://ingest-cluster.kusto.fabric.microsoft.com",
      "Raw",
      "https://example.test/a.parquet",
      database = "Telemetry",
      format = "parquet",
      validation_policy = list(ValidationOptions = 1L),
      token = function(...) stop("must not authenticate")
    ),
    "only for delimited text",
    fixed = TRUE
  )
  expect_error(
    fabric_kql_ingest(
      "https://ingest-cluster.kusto.fabric.microsoft.com",
      "Raw",
      "https://example.test/a.csv",
      database = "Telemetry",
      format = "csv",
      ingest_if_not_exists = "ingest-by:batch-1",
      token = function(...) stop("must not authenticate")
    ),
    "omit the 'ingest-by:' prefix",
    fixed = TRUE
  )
})
test_that("malformed ingestion source URLs produce a validation error", {
  for (url in c(
    "https://[",
    "https://[invalid]/file.csv",
    "abfss://w@[/file"
  )) {
    expect_snapshot(kusto_ingestion_source_url(url), error = TRUE)
  }
})
