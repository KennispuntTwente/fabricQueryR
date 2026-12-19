# Fabric integration coverage: standalone Spark job definitions

test_that("a Fabric Spark job definition completes and writes its Lakehouse result", {
  manifest <- fabric_test_manifest()
  token <- fabric_test_token_provider()
  fixture <- fabric_test_manifest_item(manifest, "TestSparkJob")
  item <- list(
    id = fixture[["id"]],
    workspaceId = manifest[["workspace_id"]],
    type = fixture[["type"]],
    displayName = fixture[["display_name"]]
  )
  job <- fabric_job_run(item, token = token)
  result <- fabric_job_wait(job, timeout = 1200, cancel_on_timeout = TRUE)

  expect_s3_class(result, "fabric_job_instance")
  expect_equal(result[["status"]], "Completed")
  expect_equal(result[["item_id"]], fixture[["id"]])

  lakehouse <- fabric_test_manifest_item(manifest, "TestLakehouse")
  marker <- fabric_onelake_read_delta_table(
    table_path = lakehouse[["tables"]][["spark_job_result"]],
    workspace_name = manifest[["workspace_id"]],
    lakehouse_name = lakehouse[["id"]],
    schema = lakehouse[["schema"]],
    token = token,
    verbose = FALSE
  )
  expect_equal(marker[["mode"]], "success")
  expect_equal(as.numeric(marker[["row_count"]]), 3)
})
