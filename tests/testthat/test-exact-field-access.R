test_that("the field access check distinguishes R operators from literal text", {
  code <- parse(text = c(
    "record$name", "record$name <- value", "`$`(record, name)",
    "lapply(x, `$`, name)", "'$'(record, name)",
    "record[['name']]", "list(`$top` = 1)", "'record$name'", "# record$name"
  ), keep.source = TRUE)
  expect_identical(dollar_access_locations(code), c("1:7", "2:7", "3:1", "4:11", "5:1"))
})

test_that("package and test code use exact field names to prevent partial matches", {
  # CI checks the whole repository, including test files excluded on CRAN.
  skip_on_cran()
  # R CMD check unpacks the source separately. Coverage runs the installed
  # tests, where DESCRIPTION is present but R/ contains only a lazy loader.
  base <- testthat::test_path("..", "..")
  roots <- c(
    base, file.path(base, "00_pkg_src", "fabricQueryR"),
    Sys.getenv("GITHUB_WORKSPACE", unset = NA_character_)
  )
  # The check directory itself also contains tests/testthat.R. Only scan
  # a directory that contains both the package sources and the tests.
  roots <- roots[
    !is.na(roots) & file.exists(file.path(roots, "DESCRIPTION")) &
      dir.exists(file.path(roots, "R")) &
      file.exists(file.path(roots, "tests", "testthat.R")) &
      !file.exists(file.path(roots, "Meta", "package.rds"))
  ]
  skip_if_not(length(roots) > 0L, "Package sources are unavailable")
  root <- roots[[1L]]
  paths <- unlist(lapply(c("R", "tests"), function(folder) {
    files <- list.files(
      file.path(root, folder), pattern = "[.][Rr]$", all.files = TRUE, recursive = TRUE
    )
    expect_gt(length(files), 0L)
    file.path(folder, files)
  }), use.names = FALSE)
  violations <- unlist(lapply(paths, function(path) {
    code <- parse(file = file.path(root, path), keep.source = TRUE, encoding = "UTF-8")
    locations <- dollar_access_locations(code)
    if (length(locations)) paste0(path, ":", locations)
  }), use.names = FALSE)
  expect_true(
    length(violations) == 0L,
    info = paste(
      'Use record[["name"]] for exact access.',
      "If name is missing, record$name can silently match nameBackup and select the wrong table or workspace.",
      paste(violations, collapse = "\n"), sep = "\n"
    )
  )
})
