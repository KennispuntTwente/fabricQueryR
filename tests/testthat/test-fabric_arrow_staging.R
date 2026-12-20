test_that("Arrow data columns cannot mask table or schema members", {
  skip_if_not_installed("arrow")
  data <- data.frame(schema = 1:3, names = 4:6, fields = 7:9, num_rows = 10:12, Slice = 13:15)
  table <- arrow::Table[["create"]](data)
  prepared <- .fabric_parquet_prepare_data(table, "test")
  expect_identical(prepared[["names"]], names(data))
  expect_identical(as.data.frame(pbi_dax_arrow_tibble(table)), data)
  directory <- withr::local_tempdir()
  files <- .fabric_parquet_write_dataset(
    prepared, directory, "snappy", target_file_size = 1024^2,
    max_rows_per_file = 2, caller = "test", error_class = "fabric_arrow_error"
  )
  expect_length(files[["paths"]], 2L)
  expect_identical(arrow::read_parquet(files[["paths"]][[1L]])[["Slice"]], 13:14)
})

test_that("Power BI streams keep milliseconds in Parquet files and table loads", {
  skip_if_not_installed("arrow")
  ms <- c(1743637905123, 1743637905990, -14234001, NA_real_)
  values <- arrow::as_arrow_array(bit64::as.integer64(ms))[["cast"]](arrow::date64())
  table <- arrow::arrow_table(instant = values, id = seq_along(ms))
  ipc <- withr::local_tempfile(fileext = ".arrows")
  arrow::write_ipc_stream(table, ipc)
  stream <- function() pbi_parse_dax_arrow_response(ipc, result = "arrow_stream")
  read_ms <- function(path) {
    instant <- arrow::read_parquet(path)[["instant"]]
    expect_s3_class(instant, "POSIXct")
    round(as.numeric(instant) * 1000)
  }

  path <- withr::local_tempfile(fileext = ".parquet")
  .fabric_parquet_write_stream(
    .fabric_parquet_prepare_data(stream(), "test"), path, "snappy", "test", "fabric_error"
  )
  expect_identical(read_ms(path), ms)
  parts <- .fabric_parquet_write_dataset(
    .fabric_warehouse_prepare_data(stream()), withr::local_tempdir(), "snappy",
    target_file_size = 1024^2, max_rows_per_file = 2L,
    caller = "test", error_class = "fabric_error"
  )
  expect_identical(unlist(lapply(parts[["paths"]], read_ms), use.names = FALSE), ms)

  input <- .fabric_parquet_prepare_data(table, "test")
  expect_identical(input[["schema"]][["instant"]][["type"]][["name"]], "date64")
})

test_that("DAX instants survive Arrow conversions and OneLake file round trips", {
  skip_if_not_installed("arrow")
  ms <- bit64::as.integer64(c(1704112496789, 1704112496999, -1, NA_real_))
  instant <- arrow::as_arrow_array(ms)[["cast"]](arrow::date64())
  batch <- arrow::record_batch(
    id = 1:4, instant = instant, encoded = arrow::call_function("dictionary_encode", instant)
  )
  ipc <- withr::local_tempfile(fileext = ".arrows")
  arrow::write_ipc_stream(arrow::RecordBatchReader[["create"]](batch, batch), ipc)
  directory <- withr::local_tempdir()
  local_mocked_bindings(
    fabric_onelake_upload = function(source, path, ...) {
      stopifnot(file.copy(source, file.path(directory, basename(path)), overwrite = TRUE))
      list()
    },
    fabric_onelake_download = function(dest, path, ...) {
      file.copy(file.path(directory, basename(path)), dest, overwrite = TRUE)
    }
  )
  stream <- function() pbi_parse_dax_arrow_response(ipc, result = "arrow_stream")
  fabric_onelake_write_file("ws", "Sales.Lakehouse", "Files/events.arrow", stream())
  inputs <- list(
    direct = stream,
    reader = function() arrow::as_record_batch_reader(stream()),
    table = function() arrow::as_arrow_table(stream()),
    reopened = function() fabric_onelake_read_file(
      "ws", "Sales.Lakehouse", "Files/events.arrow", result = "arrow_stream"
    )
  )
  expected <- c(
    "2024-01-01 12:34:56.789Z", "2024-01-01 12:34:56.999Z",
    "1969-12-31 23:59:59.999Z", NA_character_
  )
  for (name in names(inputs)) {
    input <- inputs[[name]]
    fabric_onelake_write_file("ws", "Sales.Lakehouse", "Files/events.csv", input(), na = "missing")
    result <- utils::read.csv(
      file.path(directory, "events.csv"), colClasses = "character", na.strings = "missing"
    )
    expect_identical(result[["instant"]], rep(expected, 2L))
    expect_identical(result[["encoded"]], rep(expected, 2L))
    expect_identical(result[["id"]], rep(as.character(1:4), 2L))
    parquet <- paste0(name, ".parquet")
    fabric_onelake_write_file("ws", "Sales.Lakehouse", paste0("Files/", parquet), input())
    saved <- arrow::read_parquet(file.path(directory, parquet), mmap = FALSE)
    for (field in c("instant", "encoded")) {
      expect_s3_class(saved[[field]], "POSIXct")
      expect_identical(round(as.numeric(saved[[field]]) * 1000), rep(as.numeric(ms), 2L))
    }
  }

  dates <- arrow::arrow_table(day = arrow::as_arrow_array(as.Date("2024-01-01"), type = arrow::date64()))
  fabric_onelake_write_file("ws", "Sales.Lakehouse", "Files/days.csv", dates, include_header = FALSE)
  expect_identical(readLines(file.path(directory, "days.csv")), "2024-01-01")
})

test_that("OneLake CSV writes UTC timestamps at their original precision", {
  skip_if_not_installed("arrow")
  csv <- withr::local_tempfile(fileext = ".csv")
  local_mocked_bindings(
    fabric_onelake_upload = function(source, ...) {
      file.copy(source, csv, overwrite = TRUE)
      list()
    }
  )
  write_csv <- function(data) {
    fabric_onelake_write_file("ws", "Sales.Lakehouse", "Files/events.csv", data)
    utils::read.csv(csv, colClasses = "character")
  }
  seconds <- as.POSIXct(c(1.25, NA), origin = "1970-01-01", tz = "UTC")
  result <- write_csv(data.frame(instant = seconds))
  expect_identical(result[["instant"]], c("1970-01-01 00:00:01.250000Z", NA_character_))

  values <- arrow::as_arrow_array(bit64::as.integer64(c(-1, NA_real_)))
  timestamps <- arrow::arrow_table(
    utc = values[["cast"]](arrow::timestamp("ns", timezone = "UTC")),
    local = values[["cast"]](arrow::timestamp("ms"))
  )
  result <- write_csv(timestamps)
  expect_identical(result[["utc"]], c("1969-12-31 23:59:59.999999999Z", NA_character_))
  expect_identical(result[["local"]], c("1969-12-31 23:59:59.999", NA_character_))
})

test_that("Parquet staging writes batches and bounded files", {
  skip_if_not_installed("arrow")
  table <- arrow::Table[["create"]](value = 1:5)
  path <- withr::local_tempfile(fileext = ".parquet")
  prepared <- .fabric_parquet_prepare_data(table, "test")
  written <- .fabric_parquet_write_stream(
    prepared,
    path,
    "snappy",
    "test",
    "fabric_arrow_error"
  )
  expect_equal(written[["rows"]], 5)
  expect_identical(arrow::read_parquet(path)[["value"]], 1:5)

  directory <- withr::local_tempdir()
  prepared <- .fabric_parquet_prepare_data(table, "test")
  files <- .fabric_parquet_write_dataset(
    prepared,
    directory,
    "snappy",
    target_file_size = 1024^2,
    max_rows_per_file = 2,
    caller = "test",
    error_class = "fabric_arrow_error"
  )
  expect_identical(files[["rows_per_file"]], c(2, 2, 1))
  expect_identical(
    unlist(lapply(files[["paths"]], function(path) {
      arrow::read_parquet(path)[["value"]]
    })),
    1:5
  )
})
test_that("Parquet staging preserves existing files when a part collides", {
  skip_if_not_installed("arrow")
  for (part in c(1L, 2L)) {
    directory <- withr::local_tempdir()
    existing <- file.path(directory, sprintf("part-%05d.parquet", part))
    original <- charToRaw("existing file contents")
    writeBin(original, existing)
    prepared <- .fabric_parquet_prepare_data(data.frame(value = 1:3), "test")

    expect_snapshot(
      .fabric_parquet_write_dataset(
        prepared,
        directory,
        "snappy",
        target_file_size = 1024^2,
        max_rows_per_file = 1,
        caller = "test",
        error_class = "fabric_arrow_error"
      ),
      error = TRUE
    )
    expect_identical(readBin(existing, "raw", n = 100), original)
    expect_identical(list.files(directory), basename(existing))
  }
})
