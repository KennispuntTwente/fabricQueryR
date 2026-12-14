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
