test_that("a rejected Livy poll leaves the original execution target and state intact", {
  a <- "aaaaaaaa-1111-4111-8111-111111111111"
  b <- "bbbbbbbb-2222-4222-8222-222222222222"
  url <- "https://example.test/livy"
  reply <- list(id = a, state = "starting")
  local_mocked_bindings(fabric_livy_json = function(method, url, ...) {
    if (method == "POST") {
      expect_match(url, "/backing/repls/repl/statements$")
      return(list(id = 1L, state = "running"))
    }
    reply
  })
  session <- fabric_livy_session_attach(url, c(prod = a), high_concurrency = TRUE,
                                        token = "offline", verbose = FALSE)
  batch <- fabric_livy_batch_attach(url, c(prod = a), token = "offline", verbose = FALSE)
  reply <- list(id = toupper(a), state = "idle", sessionId = "backing", replId = "repl")
  initial <- session[["status"]]()
  for (change in list(list(id = b), list(sessionId = "other"), list(replId = "other"))) {
    reply <- utils::modifyList(initial, change)
    reply[["state"]] <- "dead"
    expect_error(session[["status"]](), class = "fabric_livy_protocol_error")
    expect_identical(session[["status"]](refresh = FALSE), initial)
    expect_identical(session[["state"]], "idle")
  }
  statement <- session[["submit"]]("SELECT 1", "sql")
  reply <- list(id = 2L, state = "available")
  expect_error(statement[["status"]](), class = "fabric_livy_protocol_error")
  expect_identical(statement[["state"]], "running")
  reply[["id"]] <- "1"
  expect_identical(statement[["status"]]()[["state"]], "available")
  reply <- list(id = b, state = "dead")
  expect_error(batch[["status"]](), class = "fabric_livy_protocol_error")
  expect_identical(batch[["status"]](refresh = FALSE)[["id"]], a)
  expect_identical(batch[["state"]], "starting")
})

test_that("a high-concurrency poll remembers the session while waiting for its REPL", {
  reply <- list(id = "context", state = "AcquiringHighConcurrencySession")
  local_mocked_bindings(fabric_livy_json = function(...) reply)
  session <- fabric_livy_session(
    "https://example.test/livy", high_concurrency = TRUE, token = "offline", verbose = FALSE
  )
  reply[["sessionId"]] <- "backing"
  session[["status"]]()
  expect_identical(session[["session_id"]], "backing")
  expect_null(session[["repl_id"]])
  reply <- list(id = "context", state = "Idle", sessionId = "other", replId = "repl")
  expect_error(session[["status"]](), class = "fabric_livy_protocol_error")
  expect_null(session[["repl_id"]])
  reply[["sessionId"]] <- "backing"
  session[["wait"]](timeout = 5, poll_interval = 0)
  expect_identical(session[["repl_id"]], "repl")
})

test_that("a similar field name cannot supply a Livy execution ID", {
  withr::local_options(list(warnPartialMatchDollar = TRUE))
  id <- "aaaaaaaa-1111-4111-8111-111111111111"
  url <- "https://example.test/livy"
  reply <- list(identifier = id, state = "idle")
  local_mocked_bindings(fabric_livy_json = function(...) reply)
  expect_error(fabric_livy_session_attach(url, id, token = "offline", verbose = FALSE),
               class = "fabric_livy_protocol_error")
  expect_error(fabric_livy_batch_attach(url, id, token = "offline", verbose = FALSE),
               class = "fabric_livy_protocol_error")
  expect_error(fabric_livy_statement_collection(list(total = 1, statements = list(reply))),
               class = "fabric_livy_protocol_error")
  expect_error(fabric_livy_session(url, token = "offline", verbose = FALSE),
               "session response id")
})
