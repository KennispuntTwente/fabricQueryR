# Fabric integration coverage: high-concurrency Livy lifecycles

test_that("high-concurrency Livy handles have independent lifecycles", {
  fabric_test_hc_lifecycle(
    require_packed = fabric_test_feature_required("packed-livy")
  )
})

test_that("a one-off high-concurrency Livy query uses the supplied Lakehouse URL", {
  manifest <- fabric_test_manifest()
  fixture <- fabric_test_manifest_item(manifest, "TestLakehouse")
  auth <- fabric_test_azure_auth_config()
  lakehouse <- fabric_item(
    workspace = manifest$workspace_id,
    item = fixture$id,
    type = "Lakehouse",
    detail = TRUE,
    token = fabric_test_token_provider()
  )
  result <- fabric_test_retry_capacity_rejection(function() {
    lakehouse$livy_query(
      code = "print('fabricqueryr-hc-query')",
      kind = "pyspark",
      livy_url = fixture$livy_url,
      high_concurrency = TRUE,
      session_tag = paste0("fabricqueryr-query-", basename(tempfile())),
      tenant_id = auth$tenant_id,
      client_id = auth$client_id,
      auth_args = auth$auth_args,
      timeout = 900,
      verbose = FALSE
    )
  })

  expect_identical(result$output$status, "ok")
  expect_match(
    paste(result$output$parsed, collapse = "\n"),
    "fabricqueryr-hc-query",
    fixed = TRUE
  )
})
