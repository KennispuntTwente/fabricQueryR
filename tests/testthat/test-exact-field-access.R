# Inspect R syntax so comments, regular expressions, OData parameters such
# as `$top`, and literal examples of the public R6 API remain valid.
dollar_access_locations <- function(code) {
  tokens <- utils::getParseData(code)
  if (!length(tokens)) return(character())
  tokens <- tokens[tokens[["terminal"]] & tokens[["token"]] != "COMMENT", ]
  token <- tokens[["token"]]
  text <- tokens[["text"]]
  # Include the operator as a callback and calls written in prefix form.
  operator <- token %in% c("SYMBOL", "SYMBOL_FUNCTION_CALL") &
    text %in% c("`$`", "`$<-`")
  quoted_call <- token == "STR_CONST" & text %in% c("'$'", '"$"', "'$<-'", '"$<-"') &
    c(token[-1L], "") == "'('"
  bad <- which(token == "'$'" | operator | quoted_call)
  if (!length(bad)) return(character())
  sprintf("%d:%d", tokens[["line1"]][bad], tokens[["col1"]][bad])
}

test_that("the field access check distinguishes R operators from literal text", {
  code <- parse(text = c(
    "record$name", "record$name <- value", "`$`(record, name)",
    "lapply(x, `$`, name)", "'$'(record, name)",
    "record[['name']]", "list(`$top` = 1)", "'record$name'", "# record$name"
  ), keep.source = TRUE)
  expect_identical(dollar_access_locations(code), c("1:7", "2:7", "3:1", "4:11", "5:1"))
})

test_that("package and test code use exact field names to prevent partial matches", {
  root <- testthat::test_path("..", "..")
  # R CMD check runs the tests separately from the unpacked sources.
  if (!file.exists(file.path(root, "DESCRIPTION"))) {
    root <- file.path(root, "00_pkg_src", "fabricQueryR")
  }
  skip_if_not(file.exists(file.path(root, "DESCRIPTION")), "Package sources are unavailable")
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
