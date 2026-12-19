# R strings cannot contain NUL. jsonlite would silently drop everything
# after it, including in object keys. Mask pairs of escaped backslashes so
# the literal text "\\u0000" survives, but an odd final backslash is checked.
fabric_json_parse <- function(text, ...) {
  if (
    grepl("\\u0000", text, fixed = TRUE) &&
      grepl("\\u0000", gsub("\\\\", " ", text, fixed = TRUE), fixed = TRUE)
  ) {
    .fabric_abort(
      "A JSON string contains a NUL character that R cannot represent",
      class = "fabric_json_nul_error",
      call = NULL,
      .trace = FALSE
    )
  }
  jsonlite::parse_json(text, ...)
}

# Match runs of ordinary characters or escapes without backtracking through
# every character in a long string. All passes must agree on token boundaries.
.fabric_json_string_pattern <- '"(?:[^"\\\\]++|(?:\\\\.)++)*+"'
.fabric_json_number_pattern <- "-?(?:0|[1-9][0-9]*)(?:\\.[0-9]+)?(?:[eE][+-]?[0-9]+)?"

# PCRE can warn and return a partially processed string. Using that result
# would let subsequent numbers lose precision during decoding.
.fabric_json_match_error <- function(warning) {
  .fabric_abort(
    "Could not preserve JSON numbers exactly",
    class = "fabric_json_precision_error",
    parent = warning
  )
}

.fabric_json_rewrite_numbers <- function(value, pattern, replacement) {
  pattern <- paste0(.fabric_json_string_pattern, "(*SKIP)(*F)|", pattern)
  tryCatch(
    gsub(pattern, replacement, value, perl = TRUE),
    warning = .fabric_json_match_error
  )
}

# Quote JSON number tokens without changing quoted strings. Returns valid JSON
# whose numeric values decode as their exact source text
fabric_json_quote_numbers <- function(value) {
  number <- paste0("(", .fabric_json_number_pattern, ")")
  .fabric_json_rewrite_numbers(value, number, '"\\1"')
}

# Serialize JSON while spelling IEEE-754 negative zero as a floating-point
# token. Some receivers parse integer-shaped `-0` as unsigned zero.
fabric_json_serialize <- function(value, ...) {
  encoded <- as.character(jsonlite::toJSON(value, ...))
  fabric_json_preserve_negative_zero(encoded)
}

# Rewrite only unquoted JSON negative-zero number tokens. Strings containing
# the same text and nonzero negative numbers remain unchanged.
fabric_json_preserve_negative_zero <- function(value) {
  negative_zero <- "-0(?=\\s*(?:[,}\\]]|$))"
  .fabric_json_rewrite_numbers(value, negative_zero, "-0.0")
}

# Expand a JSON number from an integer column without passing the digits
# through a double. Leave non-integers for the column validator to reject.
fabric_json_integer_token <- function(token) {
  if (!is.character(token)) return(token)
  if (!grepl("[eE]", token)) return(sub("[.]0+$", "", token))
  parts <- strsplit(sub("^-", "", token), "[eE]")[[1L]]
  mantissa <- strsplit(parts[[1L]], ".", fixed = TRUE)[[1L]]
  fraction <- if (length(mantissa) == 2L) mantissa[[2L]] else ""
  digits <- sub("^0+", "", paste0(mantissa[[1L]], fraction))
  if (!nzchar(digits)) return("0")
  significant <- sub("0+$", "", digits)
  places <- as.numeric(parts[[2L]]) - nchar(fraction) + nchar(digits) - nchar(significant)
  # A signed 64-bit integer has at most 19 digits. Bound expansion even
  # when the response contains an arbitrarily large exponent.
  if (places < 0 || places + nchar(significant) > 19) return(token)
  paste0(if (startsWith(token, "-")) "-" else "", significant, strrep("0", places))
}

# Keep integer cells exact until the service-specific range check.
fabric_json_integer_text <- function(values, invalid) {
  vapply(values, function(value) {
    if (is.null(value)) return(NA_character_)
    if (length(value) != 1L || is.na(value)) return(invalid())
    if (inherits(value, "integer64")) return(as.character(value))
    if (is.numeric(value) && is.finite(value) && value == trunc(value)) {
      return(sprintf("%.0f", value))
    }
    if (is.character(value) && grepl("^[+-]?[0-9]+$", value)) return(value)
    invalid()
  }, character(1))
}

# Restore decimal and exponent JSON leaves from a parallel lexical tree.
# Returns the original topology with only numeric source tokens replaced
fabric_json_restore_decimal_tokens <- function(value, lexical) {
  if (is.list(value) && is.list(lexical)) {
    for (index in seq_len(min(length(value), length(lexical)))) {
      value[index] <- list(fabric_json_restore_decimal_tokens(
        value[[index]],
        lexical[[index]]
      ))
    }
    return(value)
  }
  if (
    (is.integer(value) || is.double(value)) &&
      length(value) == 1L &&
      is.character(lexical) &&
      length(lexical) == 1L &&
      grepl("[.eE]", lexical)
  ) {
    return(lexical)
  }
  value
}

# Restore integer JSON leaves outside the consecutive binary64 integer range.
# Returns exact character tokens without parsing the comparison through double
fabric_json_restore_unsafe_integer_tokens <- function(value, lexical) {
  if (is.list(value) && is.list(lexical)) {
    for (index in seq_len(min(length(value), length(lexical)))) {
      value[index] <- list(fabric_json_restore_unsafe_integer_tokens(
        value[[index]],
        lexical[[index]]
      ))
    }
    return(value)
  }
  if (fabric_json_is_unsafe_integer_token(lexical)) {
    return(lexical)
  }
  value
}

# Test one lexical JSON integer against 2^53 - 1 using decimal digits only.
# Returns FALSE for non-integer tokens and values in the safe consecutive range
fabric_json_is_unsafe_integer_token <- function(value) {
  if (
    !is.character(value) ||
      length(value) != 1L ||
      !grepl("^-?(?:0|[1-9][0-9]*)$", value)
  ) {
    return(FALSE)
  }
  magnitude <- sub("^-", "", value)
  limit <- "9007199254740991"
  if (nchar(magnitude, type = "bytes") != nchar(limit, type = "bytes")) {
    return(nchar(magnitude, type = "bytes") > nchar(limit, type = "bytes"))
  }
  digits <- utf8ToInt(magnitude)
  limit_digits <- utf8ToInt(limit)
  difference <- which(digits != limit_digits)
  length(difference) > 0L &&
    digits[[difference[[1L]]]] > limit_digits[[difference[[1L]]]]
}

# A JSON null row and a record with all missing fields look alike after
# conversion. Follow the source row positions instead of inspecting the values.
fabric_json_track_null_rows <- function(data, rows, keep_empty = FALSE) {
  positions <- which(vapply(rows, is.null, logical(1)))
  nested <- any(vapply(data, inherits, logical(1), "fabric_json_rows"))
  if (length(positions) || keep_empty || nested) {
    class(data) <- c("fabric_json_rows", class(data))
  }
  if (length(positions) || keep_empty) attr(data, "null_rows") <- positions
  data
}

.fabric_json_slice_null_rows <- function(out, data, rows) {
  positions <- attr(data, "null_rows", exact = TRUE)
  if (!is.null(positions)) attr(out, "null_rows") <- which(rows %in% positions)
  # Tibble slices nested data frames through vctrs without passing their
  # row index to vec_restore(). The outer slice still knows that index.
  for (j in which(vapply(out, inherits, logical(1), "fabric_json_rows"))) {
    original <- data[[names(out)[[j]]]]
    out[[j]] <- .fabric_json_slice_null_rows(out[[j]], original, rows)
  }
  out
}

#' @export
`[.fabric_json_rows` <- function(x, i, j, drop = FALSE, ...) {
  # A single subscript selects columns.
  subscripts <- nargs() - 1L - as.integer(!missing(drop))
  if (missing(i) || subscripts < 2L) return(NextMethod())
  out <- NextMethod(drop = FALSE)
  # Use tibble's own indexing rules, including character and missing indices.
  index <- tibble::tibble(row = seq_len(nrow(x)))
  out <- .fabric_json_slice_null_rows(out, x, index[i, , drop = TRUE])
  if (drop && ncol(out) == 1L) out[[1L]] else out
}

#' @exportS3Method dplyr::dplyr_row_slice
dplyr_row_slice.fabric_json_rows <- function(data, i, ...) {
  data[i, , drop = FALSE]
}

# Changing columns leaves the original rows and their diagnostics intact.
#' @exportS3Method dplyr::dplyr_col_modify
dplyr_col_modify.fabric_json_rows <- function(data, cols) {
  out <- NextMethod()
  for (field in setdiff(names(attributes(data)), c("names", "row.names"))) {
    attr(out, field) <- attr(data, field, exact = TRUE)
  }
  out
}

# A combined result cannot claim the page count, errors or completion of
# the first input. Return a plain tibble when the source is no longer known.
.fabric_json_drop_collection <- function(out) {
  if (inherits(out, "fabric_graphql_rows")) {
    return(tibble::new_tibble(lapply(out, identity), nrow = nrow(out)))
  }
  out
}

#' @exportS3Method dplyr::dplyr_reconstruct
dplyr_reconstruct.fabric_json_rows <- function(data, template) {
  out <- NextMethod()
  attr(out, "null_rows") <- NULL
  .fabric_json_drop_collection(out)
}

# Without a row index, restoring the old positions could mark unrelated rows.
#' @exportS3Method vctrs::vec_restore
vec_restore.fabric_json_rows <- function(x, to, ...) {
  out <- NextMethod()
  attr(out, "null_rows") <- NULL
  .fabric_json_drop_collection(out)
}

#' @export
rbind.fabric_json_rows <- function(..., deparse.level = 1) {
  out <- rbind.data.frame(..., deparse.level = deparse.level)
  attr(out, "null_rows") <- NULL
  .fabric_json_drop_collection(out)
}
