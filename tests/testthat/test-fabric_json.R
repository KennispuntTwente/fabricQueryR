test_that("GraphQL and Livy track null records through tibble row selection", {
  records <- list(list(id = 1L), NULL, list(id = NULL), list(id = 4L))
  page <- graphql_parse_response(list(data = list(items = records)))
  pages <- graphql_pages_result(list(page), list(), complete = TRUE)
  results <- list(
    fabric_graphql_collect(pages, "items"),
    fabric_livy_parse_output_data(list("application/json" = records), kind = "pyspark")
  )
  for (x in results) {
    expect_identical(attr(x[2:1, ], "null_rows"), 1L)
    expect_identical(attr(x[3, ], "null_rows"), integer())
    expect_identical(attr(x[-1, ], "null_rows"), 1L)
    expect_identical(attr(x[c(2, 2, 1), ], "null_rows"), 1:2)
    expect_identical(attr(x[c(NA_integer_, 2L), ], "null_rows"), 2L)
    expect_identical(attr(x[is.na(x[["id"]]), ], "null_rows"), 1L)
    expect_identical(attr(x[0, ], "null_rows"), integer())
    expect_identical(attr(x["id"], "null_rows"), 2L)
    expect_identical(attr(x[, "id"], "null_rows"), 2L)
    expect_identical(x[2:1, "id", drop = TRUE], c(NA_integer_, 1L))
    expect_null(attr(vctrs::vec_slice(x, 2:1), "null_rows"))
    expect_null(attr(rbind(x, x), "null_rows"))
    for (plain in list(tibble::as_tibble(x), as.data.frame(x))) {
      expect_null(attr(plain[2:3, , drop = FALSE], "null_rows"))
      expect_null(attr(plain, "complete"))
    }
  }
  subset <- results[[1L]][2:1, ]
  expect_true(attr(subset, "complete"))
  expect_identical(attr(subset, "path"), "items")
})

test_that("dplyr row operations update JSON null positions", {
  skip_if_not_installed("dplyr", "1.0.0")
  records <- list(list(id = 1L), NULL, list(id = NULL), list(id = 4L))
  x <- fabric_livy_parse_output_data(list("application/json" = records), kind = "pyspark")
  expect_identical(attr(dplyr::slice(x, 2, 2, 3), "null_rows"), 1:2)
  expect_identical(attr(dplyr::filter(x, is.na(id)), "null_rows"), 1L)
  expect_identical(attr(dplyr::arrange(x, id), "null_rows"), 3L)
  expect_null(attr(dplyr::bind_rows(x, x), "null_rows"))
})

test_that("grouped GraphQL rows keep diagnostics and use the new row positions", {
  skip_if_not_installed("dplyr", "1.0.0")
  records <- list(list(id = 1L), NULL, list(id = NULL), list(id = 4L))
  page <- graphql_parse_response(list(
    data = list(items = records), errors = list(list(message = "partial"))
  ))
  pages <- graphql_pages_result(list(page), list(), complete = FALSE)
  failure <- expect_error(fabric_graphql_collect(pages, "items"),
                          class = "fabric_graphql_collection_error")
  x <- failure[["partial_data"]]
  grouped <- dplyr::group_by(x, id)
  filtered <- dplyr::filter(grouped, is.na(id))
  expect_identical(dplyr::group_vars(filtered), "id")
  expect_equal(dplyr::n_groups(filtered), 1L)
  expect_equal(dplyr::n_groups(dplyr::filter(grouped, is.na(id), .preserve = TRUE)), 3L)
  for (out in list(
    filtered, grouped[2:3, ], dplyr::ungroup(filtered),
    dplyr::select(dplyr::mutate(filtered, flag = TRUE), id),
    dplyr::filter(dplyr::rowwise(x), is.na(id))
  )) {
    expect_s3_class(out, "fabric_graphql_rows")
    expect_identical(attr(out, "null_rows"), 1L)
    for (field in c("complete", "errors", "page_count", "path")) {
      expect_identical(attr(out, field), attr(x, field))
    }
  }
  expect_identical(attr(dplyr::arrange(grouped, id), "null_rows"), 3L)
  expect_identical(attr(dplyr::slice(filtered, 2, 1, 1), "null_rows"), 2:3)
  renamed <- dplyr::rename(filtered, key = id)
  expect_identical(dplyr::group_vars(renamed), "key")
  expect_false(attr(renamed, "complete"))
  expect_equal(dplyr::n_groups(dplyr::mutate(grouped, id = 1L)), 1L)
  expect_null(attr(dplyr::bind_rows(grouped, grouped), "complete"))
  expect_null(attr(dplyr::inner_join(grouped, tibble::tibble(id = 1L), by = "id"), "null_rows"))
})

test_that("a join can replace a null row without changing the row count", {
  skip_if_not_installed("dplyr", "1.0.0")
  records <- list(list(id = 1L), NULL, list(id = 2L))
  page <- graphql_parse_response(list(data = list(items = records)))
  pages <- graphql_pages_result(list(page), list(), complete = TRUE)
  for (x in list(
    fabric_graphql_collect(pages, "items"),
    fabric_livy_parse_output_data(list("application/json" = records), kind = "pyspark")
  )) {
    joined <- dplyr::inner_join(x, tibble::tibble(id = c(1L, 1L, 2L)), by = "id")
    expect_identical(joined[["id"]], c(1L, 1L, 2L))
    expect_null(attr(joined, "null_rows"))
    expect_identical(attr(dplyr::mutate(x, flag = TRUE), "null_rows"), 2L)
  }
})

test_that("Livy slices track missing records inside nested data frames", {
  records <- jsonlite::parse_json(paste0(
    '[{"key":1,"data":{"child":{"id":null}}},{"key":2,"data":null},',
    '{"key":3,"data":{"child":null}},{"key":4,"data":{"child":{"id":10}}}]'
  ))
  x <- fabric_livy_parse_output_data(list("application/json" = records), kind = "pyspark")
  check <- function(data) {
    expect_identical(attr(data, "null_rows"), c(1L, 4L))
    expect_identical(attr(data[["child"]], "null_rows"), c(1L, 3L, 4L))
  }
  i <- c(2L, 1L, 3L, 2L)
  check(x[i, ][["data"]])
  check(x[i, "data", drop = TRUE])
  expect_null(attr(x[i, ], "null_rows"))
  if (requireNamespace("dplyr", quietly = TRUE)) {
    check(dplyr::slice(x, i)[["data"]])
    grouped <- dplyr::group_by(x, section = 1L)
    check(dplyr::slice(grouped, i)[["data"]])
    check(grouped[i, ][["data"]])
  }
})

test_that("JSON text cannot open a file named in a response", {
  withr::local_dir(withr::local_tempdir())
  path <- "example.json"
  writeLines(paste0(
    '{"schema":{"type":"struct","fields":[{"name":"k","type":"integer"}]},',
    '"headers":[{"name":"k","type":"integer"}],"data":[[42]]}'
  ), path)
  expect_identical(fabric_livy_parse_output_data(list("application/json" = path)), path)
  expect_error(fabric_livy_parse_table(path), class = "fabric_livy_protocol_error")
  expect_identical(.pbi_refresh_service_error(path), list(message = path, parse_error = TRUE))
  expect_error(kusto_table_schema_metadata(path, "schema_error"), class = "schema_error")
  expect_error(kusto_ingestion_validation_policy(path, "csv"), "valid JSON object")
  expect_error(pbi_decode_dax_json(path))
  response <- httr2::response(
    200L, headers = list("Content-Type" = "application/json"), body = charToRaw(path)
  )
  expect_error(graphql_decode_response(response, "exact"))
})

test_that("JSON decoding rejects embedded NUL without rejecting literal escapes", {
  for (n in 1:6) {
    text <- paste0('"before', strrep("\\", n), 'u0000after"')
    if (n %% 2L == 1L) {
      expect_error(fabric_json_parse(text), "NUL", class = "fabric_json_nul_error")
    } else {
      expected <- paste0("before", strrep("\\", n / 2L), "u0000after")
      expect_identical(fabric_json_parse(text), expected)
    }
  }
  expect_error(fabric_json_parse('{"key\\u0000suffix":1}'), class = "fabric_json_nul_error")
  expect_identical(fabric_json_parse('[null,"\\u0041"]'), list(NULL, "A"))
})

test_that("response readers cannot return a truncated JSON string", {
  data <- '{"data":{"value":"before\\u0000after"}}'
  response <- function_test_response(charToRaw(data))
  expect_error(graphql_decode_response(response, "exact"), class = "fabric_json_nul_error")
  expect_error(pbi_decode_dax_json(data), class = "fabric_json_nul_error")
  expect_error(fabric_livy_decode_json(data), class = "fabric_json_nul_error")
  local_mocked_bindings(.httr2_perform = function(...) response)
  expect_error(
    fabric_livy_json("GET", "https://api.fabric.microsoft.com", fabric_credential(token = "mock")),
    "NUL", class = "fabric_livy_protocol_error"
  )

  body <- charToRaw(paste0(
    '{"functionName":"fn","invocationId":"test","status":"Succeeded",',
    '"output":', data, ',"errors":[]}'
  ))
  expect_error(
    function_parse_response(function_test_response(body)),
    "NUL", class = "fabric_json_nul_error"
  )
  expect_error(
    function_parse_response(function_test_response(body, status = 403L)),
    class = "fabric_http_error"
  )
})

test_that("a long JSON string cannot hide later numbers", {
  text <- paste0(strrep("a", 5100000L), ' "123" \\ -0')
  encoded <- as.character(jsonlite::toJSON(text, auto_unbox = TRUE))
  body <- paste0(
    '{"functionName":"fn","invocationId":"test","status":"Succeeded",',
    '"output":{"text":', encoded, ',"id":18446744073709551615},"errors":[]}'
  )
  result <- function_parse_response(function_test_response(charToRaw(body)))
  expect_identical(result[["output"]][["id"]], "18446744073709551615")
  expect_identical(result[["output"]][["text"]], text)

  data <- '{"price":123456789012345.123400,"adjustment":-0}'
  value <- paste0('{"text":', encoded, ',"executionData":', data, '}')
  expect_identical(.fabric_job_json_member(value, "executionData"), data)
  tokens <- jsonlite::parse_json(fabric_json_quote_numbers(value))
  expect_identical(tokens[["executionData"]][["price"]], "123456789012345.123400")
  expect_identical(tokens[["text"]], text)
  expect_match(fabric_json_preserve_negative_zero(value), '"adjustment":-0.0', fixed = TRUE)
})

test_that("a failed numeric pass cannot return partially rewritten JSON", {
  expect_error(
    .fabric_json_rewrite_numbers("123", "(", "x"),
    class = "fabric_json_precision_error"
  )
})

test_that("shared JSON serialization preserves only numeric negative zero", {
  negative_zero <- -0
  value <- list(
    scalar = negative_zero,
    nested = list(values = c(0, negative_zero, -0.5)),
    text = c("-0", "quoted -0 remains text")
  )

  encoded <- fabric_json_serialize(
    value,
    auto_unbox = TRUE,
    null = "null",
    digits = 22
  )

  expect_match(encoded, '"scalar":-0.0', fixed = TRUE)
  expect_match(encoded, '"values":[0,-0.0,-0.5]', fixed = TRUE)
  expect_match(encoded, '"text":["-0","quoted -0 remains text"]', fixed = TRUE)
  decoded <- jsonlite::fromJSON(encoded)
  expect_identical(
    writeBin(decoded[["scalar"]], raw(), size = 8L),
    writeBin(negative_zero, raw(), size = 8L)
  )
})
