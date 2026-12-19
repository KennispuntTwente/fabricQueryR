# Surface accidental prefix matches in every test that consumes service data.
# Keep the caller's options unchanged outside the test suite.
withr::local_options(
  warnPartialMatchDollar = TRUE,
  .local_envir = testthat::teardown_env()
)
