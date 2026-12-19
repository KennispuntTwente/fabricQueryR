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
