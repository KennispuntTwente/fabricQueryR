test_that("jobs, refreshes and operations apply the entire time zone offset", {
  operation_time <- function(value) .fabric_operation_time(value, "startTimeUtc", NULL)
  reference <- as.POSIXct("2027-01-15 10:00:00", tz = "UTC")
  for (parse in list(.fabric_job_time, .pbi_refresh_time, operation_time)) {
    expect_null(parse(NULL))
    expect_equal(parse("2027-01-15T12:00:00+02:00 "), reference)
    expect_equal(parse(" 2027-01-15T04:30:00.125-0530"), reference + 0.125)
    expect_equal(parse("2027-01-15T10:00:00Z"), reference)
    expect_equal(parse("2027-01-15T10:00:00"), reference)
  }

  for (suffix in c("junk", "Zextra", "+02", "+02:60", "+25:00", "+02:00Z")) {
    stamp <- paste0("2027-01-15T12:00:00", suffix)
    expect_error(.fabric_job_time(stamp), class = "fabric_job_protocol_error")
    expect_error(.pbi_refresh_time(stamp), class = "fabric_pbi_refresh_protocol_error")
    expect_error(operation_time(stamp), class = "fabric_operation_protocol_error")
  }
})
