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
  # R CMD check unpacks the source separately. Coverage runs the installed
  # tests, where DESCRIPTION is present but R/ contains only a lazy loader.
  base <- testthat::test_path("..", "..")
  roots <- c(
    base, file.path(base, "00_pkg_src", "fabricQueryR"),
    Sys.getenv("GITHUB_WORKSPACE", unset = NA_character_)
  )
  roots <- roots[!is.na(roots) & file.exists(file.path(roots, "tests", "testthat.R")) &
    !file.exists(file.path(roots, "Meta", "package.rds"))]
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
