# Fabric integration coverage: asynchronous jobs for Fabric items
# These tests run sandbox notebooks, pipelines, and Spark job definitions, then
# check successful runs as well as failure, timeout, and cancellation behavior

test_that("Fabric item jobs complete, fail, time out, and cancel", {
  manifest <- fabric_test_manifest()
  token <- fabric_test_token_provider()
  notebook <- fabric_test_manifest_item(manifest, "JobFixtures")
  lakehouse <- fabric_test_manifest_item(manifest, "TestLakehouse")
  item <- list(
    id = notebook$id,
    workspaceId = manifest$workspace_id,
    type = notebook$type,
    displayName = notebook$display_name
  )
  # Do not inherit a high-concurrency session from an earlier test invocation
  session_tag <- paste0(
    "fabricqueryr_job_integration_",
    substr(notebook$id, 1L, 8L),
    "_",
    Sys.getpid(),
    "_",
    format(Sys.time(), "%Y%m%d%H%M%S", tz = "UTC")
  )
  completed_job <- fabric_job_run(
    item,
    parameters = list(mode = "success", marker = "integration"),
    default_lakehouse = lakehouse$id,
    session_tag = session_tag,
    token = token
  )
  expect_s3_class(completed_job, "fabric_job")
  completed <- fabric_job_wait(
    completed_job,
    timeout = 900,
    cancel_on_timeout = TRUE,
    notebook_details = TRUE
  )
  expect_s3_class(completed, "fabric_job_instance")
  expect_equal(completed$status, "Completed")
  expect_equal(
    completed$exit_value,
    "fabricqueryr-job-success:integration"
  )
  expect_true(nzchar(completed$root_activity_id))
  expect_s3_class(completed$start_time, "POSIXct")
  expect_s3_class(completed$end_time, "POSIXct")
  stable_status <- fabric_job_status(
    completed_job,
    respect_retry_after = FALSE
  )
  expect_s3_class(stable_status, "fabric_job_instance")
  expect_equal(stable_status$id, completed$id)
  expect_equal(stable_status$status, "Completed")
  detailed_status <- fabric_job_status(
    completed_job,
    notebook_details = TRUE,
    respect_retry_after = FALSE
  )
  expect_equal(detailed_status$id, completed$id)
  expect_equal(detailed_status$status, "Completed")
  expect_equal(
    detailed_status$exit_value,
    "fabricqueryr-job-success:integration"
  )
  recovered_status <- fabric_job_status(
    job_instance_id = completed$id,
    item = item,
    token = token,
    respect_retry_after = FALSE
  )
  expect_s3_class(recovered_status, "fabric_job_instance")
  expect_identical(recovered_status$id, completed$id)
  expect_identical(recovered_status$status, "Completed")
  recovered_wait <- fabric_job_wait(
    recovered_status,
    poll_interval = 2,
    timeout = 120
  )
  expect_identical(recovered_wait$id, completed$id)
  expect_identical(recovered_wait$status, "Completed")

  # The failure run deliberately avoids high-concurrency mode. Fabric keeps a
  # shared session alive when one of its statements fails, so a high-concurrency
  # run reports Completed with no exit value; only a run that owns its Spark
  # session is cancelled and surfaced to the job scheduler as Failed
  failed_job <- fabric_job_run(
    item,
    parameters = list(mode = "failure"),
    default_lakehouse = lakehouse$id,
    token = token
  )
  failed <- tryCatch(
    fabric_job_wait(
      failed_job,
      timeout = 900,
      cancel_on_timeout = TRUE
    ),
    error = identity
  )
  failure_info <- if (inherits(failed, "fabric_job_instance")) {
    paste0(
      "Fabric returned ",
      failed$status,
      "; exit value: ",
      failed$exit_value %||% "<none>",
      "; failure reason: ",
      .fabric_job_failure_text(failed$failure_reason)
    )
  } else {
    NULL
  }
  expect_true(
    inherits(failed, "fabric_job_failed"),
    info = failure_info
  )
  if (inherits(failed, "fabric_job_failed")) {
    expect_equal(failed$job_status$status, "Failed")
    expect_true(nzchar(failed$job_status$root_activity_id))
    expect_null(failed$job_status$exit_value)
    # Fabric reports the Spark session cancellation, not the notebook's own
    # exception text; that text stays in the run snapshot
    expect_true(nzchar(
      .fabric_job_failure_text(failed$job_status$failure_reason)
    ))
  }

  slow_job <- fabric_job_run(
    item,
    parameters = list(mode = "slow", delay_seconds = 600L),
    default_lakehouse = lakehouse$id,
    session_tag = session_tag,
    token = token
  )
  on.exit(try(fabric_job_cancel(slow_job), silent = TRUE), add = TRUE)
  timed_out <- rlang::catch_cnd(
    fabric_job_wait(
      slow_job,
      timeout = 2,
      cancel_on_timeout = TRUE
    ),
    classes = "error"
  )
  expect_s3_class(timed_out, "fabric_job_timeout")

  slow_job$retry_after <- 2
  cancelled <- fabric_job_wait(
    slow_job,
    poll_interval = 2,
    timeout = 600,
    error_on_failure = FALSE
  )
  expect_equal(cancelled$status, "Cancelled")
  expect_true(nzchar(cancelled$root_activity_id))
})

test_that("notebook integer64 parameters reject rounding and support exact text", {
  manifest <- fabric_test_manifest()
  token <- fabric_test_token_provider()
  fixture <- fabric_test_manifest_item(manifest, "JobFixtures")
  item <- list(
    id = fixture$id,
    workspaceId = manifest$workspace_id,
    type = fixture$type
  )
  value <- bit64::as.integer64("9223372036854775807")
  error <- rlang::catch_cnd(fabric_job_run(
    item,
    parameters = list(marker = value),
    token = token
  ))
  expect_s3_class(error, "fabric_job_parameter_precision_error")
  negative_zero_error <- rlang::catch_cnd(fabric_job_run(
    item,
    parameters = list(marker = -0),
    token = token
  ))
  expect_s3_class(negative_zero_error, "fabric_job_parameter_precision_error")
  job <- fabric_job_run(
    item,
    parameters = list(mode = "success", marker = as.character(value)),
    token = token
  )
  on.exit(try(fabric_job_cancel(job), silent = TRUE), add = TRUE)
  result <- fabric_job_wait(
    job,
    timeout = 900,
    cancel_on_timeout = TRUE,
    notebook_details = TRUE
  )
  expect_identical(result$status, "Completed")
  expect_identical(
    result$exit_value,
    "fabricqueryr-job-success:9223372036854775807"
  )
})

test_that("notebook numbers guard decimal narrowing and preserve exact Text", {
  manifest <- fabric_test_manifest()
  token <- fabric_test_token_provider()
  fixture <- fabric_test_manifest_item(manifest, "JobFixtures")
  item <- list(
    id = fixture$id,
    workspaceId = manifest$workspace_id,
    type = fixture$type
  )
  unsafe <- c(
    .Machine$double.xmin * .Machine$double.eps,
    1e-29,
    as.numeric("0x1.79ca10c924224p-67"),
    .Machine$double.xmax
  )
  for (value in unsafe) {
    error <- rlang::catch_cnd(fabric_job_run(
      item,
      parameters = list(mode = "success", marker = value),
      token = token
    ))
    expect_s3_class(error, "fabric_job_parameter_precision_error")
  }
  session_tag <- paste0("fabricqueryr_number_precision_", Sys.getpid())
  for (value in c(1e-20, 1 + .Machine$double.eps)) {
    job <- fabric_job_run(
      item,
      parameters = list(mode = "success", marker = value),
      session_tag = session_tag,
      token = token
    )
    result <- fabric_job_wait(
      job,
      timeout = 900,
      cancel_on_timeout = TRUE,
      notebook_details = TRUE
    )
    expect_identical(result$status, "Completed")
    expect_match(result$exit_value, "^fabricqueryr-job-success:")
    returned <- as.numeric(sub(
      "^fabricqueryr-job-success:",
      "",
      result$exit_value
    ))
    expect_identical(
      writeBin(returned, raw(), size = 8L),
      writeBin(value, raw(), size = 8L)
    )
  }
  text <- paste(sprintf("%.17g", unsafe), collapse = "|")
  job <- fabric_job_run(
    item,
    parameters = list(mode = "success", marker = text),
    parameter_types = c(marker = "Text"),
    session_tag = session_tag,
    token = token
  )
  result <- fabric_job_wait(
    job,
    timeout = 900,
    cancel_on_timeout = TRUE,
    notebook_details = TRUE
  )
  expect_identical(result$status, "Completed")
  expect_identical(result$exit_value, paste0("fabricqueryr-job-success:", text))
  returned_text <- sub("^fabricqueryr-job-success:", "", result$exit_value)
  returned <- as.numeric(strsplit(returned_text, "|", fixed = TRUE)[[1L]])
  expect_identical(
    writeBin(returned, raw(), size = 8L),
    writeBin(unsafe, raw(), size = 8L)
  )
})

test_that("Fabric pipeline and Spark job definition jobs complete", {
  manifest <- fabric_test_manifest()
  token <- fabric_test_token_provider()
  storage_token <- fabric_test_token_provider()
  fixtures <- c("TestPipeline", "TestSparkJob")

  for (name in fixtures) {
    fixture <- fabric_test_manifest_item(manifest, name)
    item <- list(
      id = fixture$id,
      workspaceId = manifest$workspace_id,
      type = fixture$type,
      displayName = fixture$display_name
    )
    job <- fabric_job_run(item, token = token)
    result <- fabric_job_wait(job, timeout = 1200)

    expect_s3_class(result, "fabric_job_instance")
    expect_equal(result$status, "Completed", info = name)
    expect_equal(result$item_id, fixture$id, info = name)

    if (identical(name, "TestSparkJob")) {
      lakehouse <- fabric_test_manifest_item(manifest, "TestLakehouse")
      marker <- fabric_onelake_read_delta_table(
        table_path = lakehouse$tables$spark_job_result,
        workspace_name = manifest$workspace_id,
        lakehouse_name = lakehouse$id,
        schema = lakehouse$schema,
        token = storage_token,
        verbose = FALSE
      )
      expect_equal(marker$mode, "success")
      expect_equal(as.numeric(marker$row_count), 3)
    }
  }
})
