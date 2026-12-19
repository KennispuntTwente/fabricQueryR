# Parse service timestamps as UTC, leaving missing or invalid values as NA
# so each caller can report the appropriate protocol error.
.fabric_parse_utc_time <- function(text) {
  # strptime() can accept a prefix and silently leave the offset unread.
  pattern <- paste0(
    "^\\d{4}-\\d{2}-\\d{2}T(?:[01]\\d|2[0-3]):[0-5]\\d:[0-5]\\d(?:\\.\\d+)?",
    "(?:[Zz]|[+-](?:(?:0\\d|1[0-3]):?[0-5]\\d|14:?00))?\\z"
  )
  text[!grepl(pattern, text, perl = TRUE)] <- NA_character_
  clean <- sub("[Zz]$", "", text)
  offset <- grepl("[+-]\\d{2}:?\\d{2}$", clean)
  format <- "%Y-%m-%dT%H:%M:%OS"
  if (any(offset)) {
    clean[offset] <- sub("([+-]\\d{2}):(\\d{2})$", "\\1\\2", clean[offset])
    format <- ifelse(offset, paste0(format, "%z"), format)
  }
  as.POSIXct(strptime(clean, format = format, tz = "UTC"), tz = "UTC")
}
