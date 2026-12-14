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
  expect_identical(result$output$id, "18446744073709551615")
  expect_identical(result$output$text, text)

  data <- '{"price":123456789012345.123400,"adjustment":-0}'
  value <- paste0('{"text":', encoded, ',"executionData":', data, '}')
  expect_identical(.fabric_job_json_member(value, "executionData"), data)
  tokens <- jsonlite::parse_json(fabric_json_quote_numbers(value))
  expect_identical(tokens$executionData$price, "123456789012345.123400")
  expect_identical(tokens$text, text)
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
    writeBin(decoded$scalar, raw(), size = 8L),
    writeBin(negative_zero, raw(), size = 8L)
  )
})
