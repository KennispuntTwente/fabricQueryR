test_that("KQL table discovery returns listing and schema metadata", {
  commands <- character()
  audiences <- character()
  provider <- function(audience, force_refresh = FALSE) {
    audiences <<- c(audiences, audience)
    "kusto-token"
  }
  listing <- kusto_export_test_table(
    c(
      TableName = "String",
      DatabaseName = "String",
      Folder = "String",
      DocString = "String"
    ),
    list(
      list(
        "Events",
        "11111111-1111-4111-8111-111111111111",
        "Production",
        "Event stream"
      ),
      list("Metrics", "11111111-1111-4111-8111-111111111111", "", "")
    )
  )
  schema <- kusto_export_test_table(
    c(DatabaseSchema = "String"),
    list(list(as.character(jsonlite::toJSON(
      list(
        Databases = list(
          Telemetry = list(
            Name = "Telemetry",
            Tables = list(
              Events = list(
                Name = "Events",
                OrderedColumns = list(list(
                  Name = "id",
                  Type = "System.Int32"
                ))
              ),
              Metrics = list(
                Name = "Metrics",
                OrderedColumns = list(list(
                  Name = "id",
                  Type = "System.Double"
                ))
              )
            )
          )
        )
      ),
      auto_unbox = TRUE
    ))))
  )
  httr2::local_mocked_responses(function(req) {
    command <- req[["body"]][["data"]][["csl"]]
    commands <<- c(commands, command)
    table <- if (identical(command, ".show tables")) listing else schema
    kusto_export_test_response(table)
  })

  tables <- fabric_kql_tables(
    list(
      id = "11111111-1111-4111-8111-111111111111",
      type = "KQLDatabase",
      displayName = "Telemetry",
      query_service_uri = "https://cluster.kusto.fabric.microsoft.com"
    ),
    token = provider
  )

  expect_s3_class(tables, "tbl_df")
  expect_equal(tables[["name"]], c("Events", "Metrics"))
  expect_equal(tables[["database"]], rep("Telemetry", 2L))
  expect_equal(tables[["folder"]], c("Production", ""))
  expect_equal(tables[["description"]], c("Event stream", ""))
  expect_equal(tables[["columns"]][[1L]][[1L]][["Name"]], "id")
  expect_equal(tables[["columns"]][[2L]][[1L]][["Type"]], "System.Double")
  expect_equal(tables[["raw"]][[1L]][["TableName"]], "Events")
  expect_equal(
    tables[["raw"]][[1L]][["DatabaseName"]],
    "11111111-1111-4111-8111-111111111111"
  )
  expect_equal(
    commands,
    c(
      ".show tables",
      ".show database ['Telemetry'] schema as json"
    )
  )
  expect_equal(audiences, rep(.fabric_audience[["kusto"]], 2L))
})

test_that("KQL table discovery can skip detail and retain an empty shape", {
  calls <- 0L
  httr2::local_mocked_responses(function(req) {
    calls <<- calls + 1L
    kusto_export_test_response(kusto_export_test_table(
      c(
        TableName = "String",
        DatabaseName = "String",
        Folder = "String",
        DocString = "String"
      )
    ))
  })

  tables <- fabric_kql_tables(
    "https://cluster.kusto.fabric.microsoft.com",
    database = "Telemetry",
    detail = FALSE,
    token = "kusto-token"
  )

  expect_s3_class(tables, "tbl_df")
  expect_named(
    tables,
    c(
      "name",
      "database",
      "folder",
      "description",
      "columns",
      "schema_metadata",
      "raw"
    )
  )
  expect_equal(nrow(tables), 0L)
  expect_equal(calls, 1L)
})

test_that("KQL schema discovery resolves Fabric database display names", {
  tables <- list(Events = list(Name = "Events"))
  internal <- list(
    Databases = list(
      `11111111-1111-4111-8111-111111111111` = list(
        Name = "11111111-1111-4111-8111-111111111111",
        PrettyName = "Telemetry",
        Tables = tables
      )
    )
  )
  scoped <- internal
  scoped[["Databases"]][[1L]][["PrettyName"]] <- NULL

  expect_identical(
    kusto_database_schema_tables(
      internal,
      "Telemetry",
      "fabric_kql_tables_error"
    ),
    tables
  )
  expect_identical(
    kusto_database_schema_tables(
      scoped,
      "Telemetry",
      "fabric_kql_tables_error"
    ),
    tables
  )
})

test_that("KQL reads and writes never trim table or column names", {
  cluster <- "https://cluster.kusto.fabric.microsoft.com"
  local_mocked_bindings(fabric_kql_query = function(...) stop("unexpected query"))
  for (name in c(" Orders", "Orders ")) {
    expect_error(
      fabric_kql_read_table(cluster, name, database = "Sales"),
      "leading or trailing", class = "fabric_kql_read_error"
    )
    expect_error(
      kusto_resolve_ingestion_target(cluster, "Sales", name), "leading or trailing"
    )
    expect_error(kusto_write_identifier(name, "data column"), class = "fabric_kql_schema_error")
  }
  for (columns in list(" ID", "ID ", c("ID", " ID"))) {
    expect_error(
      fabric_kql_read_table(cluster, "Order lines", database = "Sales", columns = columns),
      "leading or trailing", class = "fabric_kql_read_error"
    )
  }
  expect_identical(kusto_write_identifier("Order lines", "table"), "['Order lines']")
})

test_that("KQL table reader delegates a safely parameterized projection", {
  captured <- NULL
  expected <- tibble::tibble(id = 1L, `display name` = "alpha")
  local_mocked_bindings(
    fabric_kql_query = function(...) {
      captured <<- list(...)
      expected
    }
  )
  hostile_table <- "Events'); drop table Other; --"

  result <- fabric_kql_read_table(
    list(
      type = "KQLDatabase",
      displayName = "Telemetry",
      query_service_uri = "https://cluster.kusto.fabric.microsoft.com"
    ),
    list(name = hostile_table),
    columns = c("id", "display name"),
    limit = 25,
    request_properties = list(servertimeout = "30s"),
    timeout = 900,
    retain_raw_frames = TRUE,
    token = "kusto-token"
  )

  expect_identical(result, expected)
  expect_identical(
    captured[["parameters"]],
    list(
      `_fabricqueryr_table` = hostile_table
    )
  )
  expect_false(grepl(hostile_table, captured[["query"]], fixed = TRUE))
  expect_match(
    captured[["query"]],
    "table(_fabricqueryr_table)",
    fixed = TRUE
  )
  expect_match(
    captured[["query"]],
    "| project ['id'], ['display name']",
    fixed = TRUE
  )
  expect_match(captured[["query"]], "| take 25", fixed = TRUE)
  expect_identical(captured[["request_properties"]], list(servertimeout = "30s"))
  expect_identical(captured[["timeout"]], 900)
  expect_true(captured[["retain_raw_frames"]])
  expect_identical(captured[["token"]], "kusto-token")

  fabric_kql_read_table(
    "https://cluster.kusto.fabric.microsoft.com",
    "Events",
    database = "Telemetry",
    token = "kusto-token"
  )
  expect_false(grepl("| project", captured[["query"]], fixed = TRUE))
  expect_false(grepl("| take", captured[["query"]], fixed = TRUE))
})

test_that("KQL table reader validates projections and limits before querying", {
  calls <- 0L
  local_mocked_bindings(
    fabric_kql_query = function(...) {
      calls <<- calls + 1L
      tibble::tibble()
    }
  )
  read <- function(...) {
    fabric_kql_read_table(
      "https://cluster.kusto.fabric.microsoft.com",
      "Events",
      database = "Telemetry",
      token = "token",
      ...
    )
  }

  expect_error(read(columns = character()), class = "fabric_kql_read_error")
  expect_error(read(columns = c("id", "id")), class = "fabric_kql_read_error")
  expect_error(
    read(columns = "id | take 0"),
    class = "fabric_kql_read_error"
  )
  for (limit in list(-1, 1.5, Inf, NA_real_, c(1, 2), 2^31)) {
    expect_error(read(limit = limit), class = "fabric_kql_read_error")
  }
  expect_equal(calls, 0L)
})

test_that("KQL database objects and listed tables reject conflicting database names", {
  sales <- list(
    id = "sales", type = "KQLDatabase", displayName = "Sales",
    query_service_uri = "https://alpha.kusto.fabric.microsoft.com"
  )
  expect_identical(kusto_resolve_target(sales, " sales ")[["database"]], "Sales")
  expect_error(kusto_resolve_target(sales, "Research"), class = "fabric_kql_target_conflict")
  row <- tibble::tibble(name = "Orders", database = "Research")
  expect_error(fabric_kql_read_table(sales, row), class = "fabric_kql_target_conflict")
})

test_that("a KQL listing distinguishes same-named databases and clusters", {
  db <- list(
    id = "11111111-1111-4111-8111-111111111111", type = "KQLDatabase",
    displayName = "Telemetry", query_service_uri = "https://alpha.kusto.fabric.microsoft.com"
  )
  other <- db
  other[["id"]] <- "22222222-2222-4222-8222-222222222222"
  beta <- "https://beta.kusto.fabric.microsoft.com"
  httr2::local_mocked_responses(function(req) {
    owner <- if (startsWith(req[["url"]], beta)) other[["id"]] else "Telemetry"
    kusto_export_test_response(kusto_export_test_table(
      c(TableName = "String", DatabaseName = "String", Folder = "String", DocString = "String"),
      list(list("Events", owner, "", ""))
    ))
  })
  first <- fabric_kql_tables(db, detail = FALSE, token = "test")
  second <- fabric_kql_tables(beta, "Telemetry", detail = FALSE, token = "test")
  rows <- rbind(first, second)
  local_mocked_bindings(fabric_kql_query = function(parameters, ...) parameters[[1L]])
  expect_error(fabric_kql_read_table(other, rows[1, ]), class = "fabric_kql_target_conflict")
  expect_error(
    fabric_kql_read_table(beta, rows[1, ], "Telemetry"), class = "fabric_kql_target_conflict"
  )
  same <- db
  same[["query_service_uri"]] <- "https://ALPHA.kusto.fabric.microsoft.com:443/v1/rest/query"
  expect_identical(fabric_kql_read_table(same, rows[1, ]), "Events")
  selected <- as.list(rows[1, ])
  expect_identical(fabric_kql_read_table(same, selected), "Events")
  expect_error(fabric_kql_read_table(other, selected), class = "fabric_kql_target_conflict")
  expect_error(
    fabric_kql_read_table(beta, selected, "Telemetry"), class = "fabric_kql_target_conflict"
  )
  same[["query_service_uri"]] <- beta
  expect_error(fabric_kql_read_table(same, rows[2, ]), class = "fabric_kql_target_conflict")
  same[["id"]] <- other[["id"]]
  expect_identical(fabric_kql_read_table(same, rows[2, ]), "Events")
  expect_identical(fabric_kql_read_table(other, first[["name"]]), "Events")
})

test_that("KQL targets normalize direct and discovered coordinates", {
  direct <- kusto_resolve_target(
    "https://cluster.kusto.fabric.microsoft.com/",
    "Telemetry"
  )
  expect_equal(
    direct[["url"]],
    "https://cluster.kusto.fabric.microsoft.com/v2/rest/query"
  )
  expect_equal(direct[["database"]], "Telemetry")

  explicit_default_port <- kusto_resolve_target(
    "https://cluster.kusto.fabric.microsoft.com:443",
    "Telemetry"
  )
  expect_equal(
    explicit_default_port[["url"]],
    "https://cluster.kusto.fabric.microsoft.com:443/v2/rest/query"
  )

  upgraded <- kusto_resolve_target(
    "https://cluster.kusto.fabric.microsoft.com/v1/rest/query",
    "Telemetry"
  )
  expect_match(upgraded[["url"]], "/v2/rest/query$", perl = TRUE)

  complete_with_slash <- kusto_resolve_target(
    "https://cluster.kusto.fabric.microsoft.com/v2/rest/query/",
    "Telemetry"
  )
  expect_equal(
    complete_with_slash[["url"]],
    "https://cluster.kusto.fabric.microsoft.com/v2/rest/query"
  )
  upgraded_with_slash <- kusto_resolve_target(
    "https://cluster.kusto.fabric.microsoft.com/v1/rest/query/",
    "Telemetry"
  )
  expect_equal(
    upgraded_with_slash[["url"]],
    "https://cluster.kusto.fabric.microsoft.com/v2/rest/query"
  )

  discovered <- kusto_resolve_target(list(
    id = "database-id",
    type = "KQLDatabase",
    displayName = "Events",
    query_service_uri = "https://cluster.kusto.fabric.microsoft.com"
  ))
  expect_equal(discovered[["database"]], "Events")
  expect_match(discovered[["url"]], "/v2/rest/query$", perl = TRUE)

  expect_error(
    kusto_resolve_target(list(
      id = "eventhouse-id",
      type = "Eventhouse",
      query_service_uri = "https://cluster.kusto.fabric.microsoft.com"
    )),
    "database is required",
    fixed = TRUE
  )
  expect_error(
    kusto_resolve_target("http://cluster.test", "Events"),
    "valid HTTPS",
    fixed = TRUE
  )
  expect_error(
    kusto_resolve_target(
      "https://cluster.kusto.fabric.microsoft.com:8443",
      "Events"
    ),
    "default port (443)",
    fixed = TRUE
  )
  expect_error(
    kusto_resolve_target(
      "https://cluster.kusto.fabric.microsoft.com/unexpected",
      "Events"
    ),
    "service root",
    fixed = TRUE
  )
  expect_equal(
    kusto_resolve_target(
      "https://trusted.example",
      "Events"
    )[["url"]],
    "https://trusted.example/v2/rest/query"
  )
  expect_error(
    kusto_resolve_target(
      "https://cluster.kusto.fabric.microsoft.com?token=leak",
      "Events"
    ),
    "valid HTTPS",
    fixed = TRUE
  )
})

test_that("KQL parameter values are encoded without query interpolation", {
  encoded <- kusto_encode_parameters(list(
    text = "safe ' value; --",
    count = bit64::as.integer64("9007199254740993"),
    enabled = TRUE,
    at = as.POSIXct("2026-07-24 12:30:00", tz = "UTC"),
    day = as.Date("2026-07-24"),
    elapsed = as.difftime(90, units = "secs"),
    values = c("A", "B")
  ))

  expect_equal(encoded[["text"]], "safe ' value; --")
  expect_equal(encoded[["count"]], "9007199254740993")
  expect_equal(encoded[["enabled"]], "true")
  expect_equal(encoded[["at"]], "datetime(2026-07-24T12:30:00.0000000Z)")
  expect_equal(encoded[["day"]], "datetime(2026-07-24)")
  expect_equal(encoded[["elapsed"]], "timespan(90s)")
  expect_equal(encoded[["values"]], 'dynamic(["A","B"])')
  expect_equal(kusto_encode_parameter(character()), "dynamic([])")
  expect_equal(kusto_encode_parameter(list()), "dynamic([])")
  expect_equal(
    kusto_encode_parameter(setNames(list(), character())),
    "dynamic({})"
  )
  expect_equal(kusto_encode_parameter(NaN), "real(nan)")
  expect_equal(kusto_encode_parameter(Inf), "real(+inf)")
  expect_equal(kusto_encode_parameter(-Inf), "real(-inf)")
  expect_error(
    kusto_encode_parameter(as.difftime(Inf, units = "secs")),
    "must be finite",
    fixed = TRUE
  )
  expect_error(kusto_encode_parameters(list("bad-name" = 1)), "identifiers")
  expect_error(kusto_encode_parameters(list(missing = NA)), "cannot be NULL")
  expect_error(kusto_encode_parameters(list(missing = NULL)), "cannot be NULL")
  expect_error(kusto_encode_parameters(list(1)), "unique, non-empty names")
  expect_error(
    kusto_encode_parameters(list(
      days = as.Date(c("2026-01-01", "2026-01-02"))
    )),
    "must be scalar",
    fixed = TRUE
  )
})

test_that("KQL POSIXct parameters round to 100-nanosecond ticks", {
  epoch <- 1767225600
  value <- structure(
    epoch + 2^-21,
    class = c("POSIXct", "POSIXt"),
    tzone = "UTC"
  )

  expect_identical(
    kusto_encode_parameter(value),
    "datetime(2026-01-01T00:00:00.0000005Z)"
  )
  expect_identical(
    kusto_encode_parameter(as.POSIXct(
      1 - 2^-25,
      origin = "1970-01-01",
      tz = "UTC"
    )),
    "datetime(1970-01-01T00:00:01.0000000Z)"
  )
  expect_identical(
    kusto_encode_parameter(as.POSIXct(
      -2^-25,
      origin = "1970-01-01",
      tz = "UTC"
    )),
    "datetime(1970-01-01T00:00:00.0000000Z)"
  )
})

test_that("KQL numeric parameters ignore R's output decimal option", {
  withr::local_options(OutDec = ",")

  expect_equal(kusto_encode_parameter(1.5), "1.5")
  expect_equal(
    kusto_encode_parameter(as.difftime(1.5, units = "secs")),
    "timespan(1.5s)"
  )
})

test_that("KQL scalar parameters preserve difficult large doubles exactly", {
  values <- as.numeric(c(
    "0x1.a4a3bd7d8804dp+709",
    "-0x1.92be36a62eeeep+787",
    "0x1.7da5549086f13p+777",
    "-0x1.d2b875de02835p+938",
    "0x1.59213c73171b3p+230",
    "0x1.8455950a667a1p+226"
  ))
  withr::local_options(OutDec = ",", digits = 3L, scipen = 999L)

  encoded <- vapply(values, kusto_encode_parameter, character(1))

  expect_identical(numeric_test_decode(encoded), values)
})

test_that("KQL scalar parameters retain signed zero and ordinary integer spelling", {
  negative_zero <- as.numeric("-0.0")
  positive_zero <- as.numeric("0.0")

  encoded <- kusto_encode_parameters(list(
    negative = negative_zero,
    positive = positive_zero,
    integer = 42L,
    whole = 10000000000
  ))

  expect_identical(
    encoded,
    list(
      negative = "-0.0",
      positive = "0",
      integer = "42",
      whole = "10000000000"
    )
  )
  expect_identical(
    writeBin(as.numeric(encoded[["negative"]]), raw(), size = 8L),
    writeBin(negative_zero, raw(), size = 8L)
  )
})

test_that("KQL timespan parameters retain fixed notation for small durations", {
  seconds <- c(5e-7, -5e-7, 1.5, 10000000000)

  encoded <- vapply(
    seconds,
    function(value) {
      kusto_encode_parameter(as.difftime(value, units = "secs"))
    },
    character(1)
  )
  text <- sub("^timespan\\((.*)s\\)$", "\\1", encoded)

  expect_identical(
    grepl("^-?[0-9]+(?:\\.[0-9]+)?$", text),
    rep(TRUE, length(seconds))
  )
  expect_identical(numeric_test_decode(text), seconds)
})

test_that("KQL dynamic numbers retain the same exact values as scalar parameters", {
  smallest <- .Machine[["double.xmin"]] * .Machine[["double.eps"]]
  positive <- c(
    0,
    smallest,
    2 * smallest,
    .Machine[["double.xmin"]] - smallest,
    .Machine[["double.xmin"]],
    .Machine[["double.xmin"]] + smallest,
    1e-200,
    .Machine[["double.eps"]],
    1 - .Machine[["double.eps"]] / 2,
    1,
    1 + .Machine[["double.eps"]],
    pi,
    pi + 2 * .Machine[["double.eps"]],
    2^53 - 1,
    2^53,
    2^53 + 2,
    1e200,
    .Machine[["double.xmax"]]
  )
  values <- c(positive, -positive[-1L])
  withr::local_options(digits = 3L, OutDec = ",", scipen = 999L)

  literal <- kusto_encode_parameter(values)
  json <- substr(literal, 9L, nchar(literal) - 1L)
  decoded <- jsonlite::fromJSON(json)
  scalar_decoded <- vapply(
    values,
    \(value) numeric_test_decode(kusto_encode_parameter(value)),
    numeric(1)
  )

  expect_match(literal, "^dynamic\\(\\[")
  expect_type(decoded, "double")
  expect_identical(decoded, values)
  expect_identical(scalar_decoded, values)
})

test_that("KQL dynamic numbers round trip across binary exponents", {
  powers <- 2^seq.int(-1074L, 1023L, by = 37L)
  mantissas <- c(
    1,
    1 + .Machine[["double.eps"]],
    1.25,
    pi / 2,
    2 - .Machine[["double.eps"]]
  )
  positive <- as.vector(outer(mantissas, powers))
  values <- c(positive, -positive)

  literal <- kusto_encode_parameter(values)
  json <- substr(literal, 9L, nchar(literal) - 1L)

  expect_identical(jsonlite::fromJSON(json), values)
})

test_that("KQL dynamic objects retain nested numeric values and types", {
  values <- list(
    scalar = pi,
    nested = list(
      adjacent = c(1 - .Machine[["double.eps"]] / 2, 1 + .Machine[["double.eps"]]),
      limits = list(
        small = .Machine[["double.xmin"]] * .Machine[["double.eps"]],
        large = .Machine[["double.xmax"]]
      )
    ),
    rows = data.frame(value = c(pi, -pi), enabled = c(TRUE, FALSE)),
    numeric_text = "9007199254740993"
  )

  literal <- kusto_encode_parameter(values)
  json <- substr(literal, 9L, nchar(literal) - 1L)
  decoded <- jsonlite::fromJSON(json)

  expect_identical(decoded, values)
})

test_that("KQL dynamic parameters spell recursive negative zero as a real", {
  negative_zero <- -0
  literal <- kusto_encode_parameter(list(
    scalar = negative_zero,
    values = c(0, negative_zero),
    nested = list(value = negative_zero),
    text = "-0"
  ))

  expect_match(literal, '"scalar":-0.0', fixed = TRUE)
  expect_match(literal, '"values":[0,-0.0]', fixed = TRUE)
  expect_match(literal, '"value":-0.0', fixed = TRUE)
  expect_match(literal, '"text":"-0"', fixed = TRUE)
})

test_that("KQL exact integer parameters retain integer64 dispatch", {
  text <- c(
    "0",
    "-1",
    "9007199254740993",
    "-9007199254740993",
    "9223372036854775807",
    "-9223372036854775807"
  )

  encoded <- vapply(
    text,
    \(value) kusto_encode_parameter(bit64::as.integer64(value)),
    character(1),
    USE.NAMES = FALSE
  )
  literal <- kusto_encode_parameter(list(ids = bit64::as.integer64(text)))
  json <- substr(literal, 9L, nchar(literal) - 1L)
  decoded <- jsonlite::fromJSON(json, bigint_as_char = TRUE)

  expect_identical(encoded, text)
  expect_identical(decoded[["ids"]], text)
  expect_identical(kusto_encode_parameter(NaN), "real(nan)")
  expect_identical(kusto_encode_parameter(Inf), "real(+inf)")
  expect_identical(kusto_encode_parameter(-Inf), "real(-inf)")
})

test_that("KQL request properties retain exact dynamic numeric parameters", {
  captured <- NULL
  httr2::local_mocked_responses(function(req) {
    captured <<- req
    kusto_test_response(list(
      list(
        FrameType = "DataSetHeader",
        Version = "v2.0",
        IsProgressive = FALSE
      ),
      list(
        FrameType = "DataTable",
        TableId = 0L,
        TableKind = "PrimaryResult",
        TableName = "PrimaryResult",
        Columns = list(list(ColumnName = "value", ColumnType = "int")),
        Rows = list(list(1L))
      ),
      kusto_test_completion()
    ))
  })
  values <- c(pi, 1 + .Machine[["double.eps"]], .Machine[["double.xmin"]], 2^53 + 2)

  result <- fabric_kql_query(
    "https://cluster.kusto.fabric.microsoft.com",
    "declare query_parameters(values:dynamic); print value=1",
    database = "Events",
    parameters = list(values = values),
    token = "kusto-token"
  )
  properties <- jsonlite::fromJSON(captured[["body"]][["data"]][["properties"]])
  literal <- properties[["Parameters"]][["values"]]
  json <- substr(literal, 9L, nchar(literal) - 1L)

  expect_identical(result[["value"]], 1L)
  expect_identical(jsonlite::fromJSON(json), values)
})

test_that("Fabric-only KQL request-property restrictions are enforced", {
  for (property in c(
    "queryconsistency",
    "QUERY_WEAKCONSISTENCY_SESSION_ID"
  )) {
    options <- setNames(list("unsupported"), property)
    expect_error(
      fabric_kql_query(
        "https://cluster.kusto.fabric.microsoft.com",
        "Events | take 1",
        database = "Telemetry",
        request_properties = options,
        token = "token"
      ),
      property,
      fixed = TRUE,
      info = property
    )
  }
  expect_silent(kusto_validate_request_properties(list(
    servertimeout = "30s",
    notruncation = TRUE
  )))
  expect_error(
    kusto_named_list(
      stats::setNames(list(TRUE), NA_character_),
      "request_properties"
    ),
    "unique, non-empty names",
    fixed = TRUE
  )
})

test_that("fabric_kql_query sends a read-only v2 request with Kusto auth", {
  captured <- NULL
  response <- list(
    list(FrameType = "DataSetHeader", Version = "v2.0", IsProgressive = FALSE),
    list(
      FrameType = "DataTable",
      TableId = 0L,
      TableKind = "PrimaryResult",
      TableName = "PrimaryResult",
      Columns = list(list(ColumnName = "value", ColumnType = "int")),
      Rows = list(list(42L))
    ),
    kusto_test_completion()
  )
  httr2::local_mocked_responses(function(req) {
    captured <<- req
    kusto_test_response(response, url = req[["url"]])
  })

  audiences <- character()
  result <- fabric_kql_query(
    "https://cluster.kusto.fabric.microsoft.com",
    query = paste(
      "declare query_parameters(input:string);",
      "print value=42"
    ),
    database = "Events",
    parameters = list(input = "not interpolated ' ; --"),
    request_properties = list(servertimeout = "30s"),
    timeout = 900,
    token = function(audience, force_refresh = FALSE) {
      audiences <<- c(audiences, audience)
      "kusto-token"
    }
  )

  expect_equal(result[["value"]], 42L)
  expect_equal(audiences, "https://api.kusto.windows.net/.default")
  expect_equal(
    captured[["url"]],
    "https://cluster.kusto.fabric.microsoft.com/v2/rest/query"
  )
  expect_equal(captured[["headers"]][["x-ms-readonly"]], "true")
  expect_equal(captured[["options"]][["timeout_ms"]], 900000)
  expect_equal(captured[["body"]][["data"]][["db"]], "Events")
  expect_match(captured[["body"]][["data"]][["csl"]], "query_parameters", fixed = TRUE)
  properties <- jsonlite::fromJSON(
    captured[["body"]][["data"]][["properties"]],
    simplifyVector = FALSE
  )
  expect_equal(
    properties[["Parameters"]][["input"]],
    "not interpolated ' ; --"
  )
  expect_equal(
    properties[["Options"]][["servertimeout"]],
    "30s"
  )
  expect_match(
    properties[["ClientRequestId"]],
    "^fabricQueryR\\.Query;"
  )
  expect_equal(
    properties[["ClientRequestId"]],
    captured[["headers"]][["x-ms-client-request-id"]]
  )
})

test_that("Kusto v2 type metadata produces stable R columns", {
  json <- paste0(
    "[",
    '{"FrameType":"DataSetHeader","Version":"v2.0","IsProgressive":false},',
    '{"FrameType":"DataTable","TableId":0,"TableKind":"PrimaryResult",',
    '"TableName":"Typed","Columns":[',
    '{"ColumnName":"flag","ColumnType":"bool"},',
    '{"ColumnName":"at","ColumnType":"datetime"},',
    '{"ColumnName":"amount","ColumnType":"decimal"},',
    '{"ColumnName":"payload","ColumnType":"dynamic"},',
    '{"ColumnName":"id","ColumnType":"guid"},',
    '{"ColumnName":"small","ColumnType":"int"},',
    '{"ColumnName":"big","ColumnType":"long"},',
    '{"ColumnName":"ratio","ColumnType":"real"},',
    '{"ColumnName":"text","ColumnType":"string"},',
    '{"ColumnName":"elapsed","ColumnType":"timespan"}',
    '],"Rows":[',
    '[true,"2026-07-24T12:30:01.125Z","12.50",{"a":1},',
    '"74be27de-1e4e-49d9-b579-fe0b331d3642",7,9007199254740993,',
    '1.5,"hello","1.02:03:04.5"],',
    '[null,null,null,null,null,null,null,null,null,null]',
    ']},',
    '{"FrameType":"DataSetCompletion","HasErrors":false,"Cancelled":false}',
    "]"
  )
  frames <- jsonlite::fromJSON(
    json,
    simplifyVector = FALSE,
    bigint_as_char = TRUE
  )

  result <- kusto_parse_response(frames)

  expect_s3_class(result, "tbl_df")
  expect_equal(result[["flag"]], c(TRUE, NA))
  expect_s3_class(result[["at"]], "POSIXct")
  expect_equal(
    as.numeric(result[["at"]][[1L]]),
    as.numeric(as.POSIXct("2026-07-24 12:30:01.125", tz = "UTC")),
    tolerance = 1e-6
  )
  expect_identical(result[["amount"]], c("12.50", NA_character_))
  expect_equal(result[["payload"]][[1L]][["a"]], 1L)
  expect_null(result[["payload"]][[2L]])
  expect_equal(
    result[["id"]][[1L]],
    "74be27de-1e4e-49d9-b579-fe0b331d3642"
  )
  expect_equal(result[["small"]], c(7L, NA_integer_))
  expect_s3_class(result[["big"]], "integer64")
  expect_equal(as.character(result[["big"]]), c("9007199254740993", NA))
  expect_equal(result[["ratio"]], c(1.5, NA))
  expect_equal(result[["text"]], c("hello", NA))
  expect_s3_class(result[["elapsed"]], "difftime")
  expect_equal(as.numeric(result[["elapsed"]], units = "secs"), c(93784.5, NA))
  expect_null(names(result[["elapsed"]]))
  expect_equal(
    attr(result, "kusto_schema")[["type"]],
    c(
      "bool",
      "datetime",
      "decimal",
      "dynamic",
      "guid",
      "int",
      "long",
      "real",
      "string",
      "timespan"
    )
  )
})

test_that("KQL datetime columns apply explicit offsets and reject trailing text", {
  stamp <- "2026-01-15T12:34:56"
  times <- kusto_datetime_column(list(
    paste0(stamp, "Z"), NULL, paste0(stamp, ".125+03:00"),
    paste0(stamp, "-05:30"), stamp, paste0(stamp, "z")
  ))
  expect_identical(attr(times, "tzone"), "UTC")
  expect_equal(as.numeric(times) - as.numeric(times[1L]),
               c(0, NA, -10800 + 0.125, 19800, 0, 0))
  for (suffix in c("junk", "Zextra", ".1Z\n", "+03:60", "+25:00", "+03:00Z")) {
    expect_error(kusto_datetime_column(list(NULL, paste0(stamp, suffix))),
                 class = "fabric_kql_protocol_error")
  }
  expect_length(kusto_datetime_column(list()), 0L)
})

test_that("KQL keeps decimal digits and scale in complete and progressive tables", {
  json <- paste0(
    '[{"FrameType":"DataSetHeader","Version":"v2.0","IsProgressive":true},',
    '{"FrameType":"DataTable","TableId":0,"TableKind":"PrimaryResult",',
    '"TableName":"Sales","Columns":[{"ColumnName":"amount","ColumnType":"decimal"},',
    '{"ColumnName":"ratio","ColumnType":"real"}],',
    '"Rows":[[123456789012345.678901234,1.25],["2.00",0.5],[null,0]]},',
    '{"FrameType":"TableHeader","TableId":1,"TableKind":"PrimaryResult",',
    '"TableName":"Rates","Columns":[{"ColumnName":"rate","ColumnType":"Decimal"}]},',
    '{"FrameType":"TableFragment","TableId":1,"TableFragmentType":"DataAppend",',
    '"Rows":[[1.2300],[1.00e-5]]},',
    '{"FrameType":"TableCompletion","TableId":1,"RowCount":2},',
    '{"FrameType":"DataSetCompletion","HasErrors":false,"Cancelled":false}]'
  )
  httr2::local_mocked_responses(function(req) {
    httr2::response(
      200L, url = req[["url"]],
      headers = list("content-type" = "application/json"), body = charToRaw(json)
    )
  })
  result <- fabric_kql_query(
    "https://cluster.kusto.fabric.microsoft.com",
    query = "Sales; Rates", database = "Events", token = "token"
  )
  expect_identical(
    result[["Sales"]][["amount"]], c("123456789012345.678901234", "2.00", NA_character_)
  )
  expect_identical(result[["Sales"]][["ratio"]], c(1.25, 0.5, 0))
  expect_identical(result[["Rates"]][["rate"]], c("1.2300", "1.00e-5"))
})

test_that("Kusto decimal columns preserve exact lexical values", {
  values <- list(
    "12345678901234567890.123456789012345",
    "-12345678901234567890.123456789012345",
    "1.2300",
    NULL
  )
  expect_identical(
    kusto_convert_column(values, "decimal"),
    c(
      "12345678901234567890.123456789012345",
      "-12345678901234567890.123456789012345",
      "1.2300",
      NA_character_
    )
  )
})

test_that("KQL checks integer digits before rounding in complete and progressive results", {
  token <- "9007199254740993.0"
  httr2::local_mocked_responses(function(req) {
    body <- paste0(
      '[{"FrameType":"DataSetHeader","Version":"v2.0","IsProgressive":true},',
      '{"FrameType":"DataTable","TableId":0,"TableKind":"PrimaryResult",',
      '"TableName":"Events","Columns":[{"ColumnName":"id","ColumnType":"long"}],',
      '"Rows":[[', token, '],[null]]},',
      '{"FrameType":"TableHeader","TableId":1,"TableKind":"PrimaryResult",',
      '"TableName":"More","Columns":[{"ColumnName":"id","ColumnType":"long"}]},',
      '{"FrameType":"TableFragment","TableId":1,"TableFragmentType":"DataAppend",',
      '"Rows":[[9.223372036854775807e18],[-120e-1]]},',
      '{"FrameType":"TableCompletion","TableId":1,"RowCount":2},',
      '{"FrameType":"DataSetCompletion","HasErrors":false,"Cancelled":false}]'
    )
    httr2::response(
      200L, url = req[["url"]], headers = list("content-type" = "application/json"),
      body = charToRaw(body)
    )
  })
  query <- function() fabric_kql_query(
    "https://cluster.kusto.fabric.microsoft.com", "Events; More", database = "db", token = "test"
  )
  result <- query()
  expect_identical(as.character(result[["Events"]][["id"]]), c("9007199254740993", NA_character_))
  expect_identical(as.character(result[["More"]][["id"]]), c("9223372036854775807", "-12"))
  invalid <- c("1234567890123456789.5", "1.999999999999999999", "1e-500", "-9223372036854775809")
  for (token in invalid) {
    expect_error(query(), class = "fabric_kql_protocol_error")
  }
})

test_that("Kusto integer columns reject fractional values before conversion", {
  for (type in c("int", "long")) {
    for (bad in list(1.9, "42.7", 1 + .Machine[["double.eps"]], Inf, NaN, TRUE)) {
      expect_error(kusto_convert_column(list(bad), type), class = "fabric_kql_protocol_error")
    }
  }
  expect_identical(kusto_convert_column(list(42, "-5", NULL), "int"), c(42L, -5L, NA_integer_))
})

test_that("Kusto signed integer boundaries remain exact", {
  expect_warning(
    int <- kusto_convert_column(
      list("-2147483648", "2147483647", NULL),
      "int"
    ),
    "returning it as character",
    class = "fabric_kql_integer_boundary_warning"
  )
  expect_identical(int, c("-2147483648", "2147483647", NA_character_))

  expect_warning(
    long <- kusto_convert_column(
      list("-9223372036854775808", "9223372036854775807", NULL),
      "long"
    ),
    "returning it as character",
    class = "fabric_kql_integer_boundary_warning"
  )
  expect_identical(
    long,
    c("-9223372036854775808", "9223372036854775807", NA_character_)
  )
  expect_error(
    kusto_convert_column(list("not-a-long"), "long"),
    "invalid integer value",
    fixed = TRUE
  )
})

test_that("Kusto real specials survive numeric conversion", {
  values <- kusto_numeric_column(list("NaN", "Infinity", "-Infinity"))

  expect_true(is.nan(values[[1L]]))
  expect_identical(values[[2L]], Inf)
  expect_identical(values[[3L]], -Inf)
})

test_that("Kusto numeric JSON values ignore the display decimal option", {
  withr::local_options(OutDec = ",")

  expect_identical(
    kusto_numeric_column(list(1.5, 2L, "3.5", NULL)),
    c(1.5, 2, 3.5, NA_real_)
  )
})

test_that("Kusto Boolean conversion rejects malformed values", {
  expect_identical(
    kusto_convert_column(list(TRUE, FALSE, NULL), "bool"),
    c(TRUE, FALSE, NA)
  )
  for (value in list("true", 1L, NA, c(TRUE, FALSE))) {
    expect_error(
      kusto_convert_column(list(value), "bool"),
      "invalid Boolean value",
      fixed = TRUE,
      class = "fabric_kql_protocol_error"
    )
  }
})

test_that("multiple and progressive Kusto primary tables are assembled", {
  frames <- list(
    list(FrameType = "DataSetHeader", Version = "v2.0", IsProgressive = TRUE),
    list(
      FrameType = "TableHeader",
      TableId = 1L,
      TableKind = "PrimaryResult",
      TableName = "First",
      Columns = list(list(ColumnName = "value", ColumnType = "int"))
    ),
    list(
      FrameType = "TableFragment",
      TableId = 1L,
      FieldCount = 1L,
      TableFragmentType = "DataAppend",
      Rows = list(list(1L), list(2L))
    ),
    list(
      FrameType = "TableFragment",
      TableId = 1L,
      FieldCount = 1L,
      TableFragmentType = "DataReplace",
      Rows = list(list(3L))
    ),
    list(FrameType = "TableCompletion", TableId = 1L, RowCount = 1L),
    list(
      FrameType = "DataTable",
      TableId = 2L,
      TableKind = "PrimaryResult",
      TableName = "Second",
      Columns = list(list(ColumnName = "label", ColumnType = "string")),
      Rows = list(list("done"))
    ),
    list(
      FrameType = "DataTable",
      TableId = 3L,
      TableKind = "QueryProperties",
      TableName = "@ExtendedProperties",
      Columns = list(list(ColumnName = "Value", ColumnType = "dynamic")),
      Rows = list()
    ),
    kusto_test_completion()
  )

  result <- kusto_parse_response(frames)

  expect_s3_class(result, "fabric_kql_tables")
  expect_named(result, c("First", "Second"))
  expect_equal(result[["First"]][["value"]], 3L)
  expect_equal(result[["Second"]][["label"]], "done")
  frames[[3L]][["FieldCount"]] <- NULL
  frames[[4L]][["FieldCount"]] <- NULL
  expect_equal(kusto_parse_response(frames), result)
  frames[[3L]][["Rows"]] <- list(list(1L, 2L))
  error <- rlang::catch_cnd(kusto_parse_response(frames))
  expect_s3_class(error, "fabric_kql_protocol_error")
  expect_match(conditionMessage(error), "row width")
})

test_that("Kusto completion, cancellation, malformed, and HTTP errors fail", {
  header <- list(
    FrameType = "DataSetHeader",
    Version = "v2.0",
    IsProgressive = FALSE
  )
  expect_error(
    kusto_parse_response(list(
      header,
      kusto_test_completion(
        TRUE,
        list(list(code = "SEM0100", message = "missing table"))
      )
    )),
    "SEM0100.*missing table"
  )
  expect_error(
    kusto_parse_response(list(
      header,
      list(
        FrameType = "DataSetCompletion",
        HasErrors = FALSE,
        Cancelled = TRUE
      )
    )),
    "cancelled",
    fixed = TRUE
  )
  expect_error(kusto_parse_response(list()), "malformed v2 response")

  httr2::local_mocked_responses(function(req) {
    kusto_test_response(
      list(error = list(code = "BadRequest", message = "invalid KQL")),
      status = 400L,
      url = req[["url"]]
    )
  })
  expect_error(
    fabric_kql_query(
      "https://cluster.kusto.fabric.microsoft.com",
      query = "missing_table | take 1",
      database = "Events",
      token = "token"
    ),
    "HTTP 400.*invalid KQL"
  )
})

test_that("Kusto results retain auxiliary frames and correlation metadata", {
  frames <- list(
    list(FrameType = "DataSetHeader", Version = "v2.0", IsProgressive = FALSE),
    list(
      FrameType = "DataTable",
      TableId = 0L,
      TableKind = "PrimaryResult",
      TableName = "PrimaryResult",
      Columns = list(list(ColumnName = "value", ColumnType = "int")),
      Rows = list(list(42L))
    ),
    list(
      FrameType = "DataTable",
      TableId = 1L,
      TableKind = "QueryProperties",
      TableName = "QueryProperties",
      Columns = list(list(ColumnName = "Key", ColumnType = "string")),
      Rows = list(list("best_effort_warning"))
    ),
    list(
      FrameType = "DataSetCompletion",
      HasErrors = FALSE,
      Cancelled = FALSE,
      Warnings = list("Some shards were unavailable")
    )
  )
  result <- kusto_parse_response(
    frames,
    retain_raw_frames = TRUE,
    metadata = list(
      client_request_id = "client-id",
      request_id = "request-id",
      activity_id = "activity-id",
      response_headers = list(
        `x-ms-request-id` = "request-id",
        Authorization = "Bearer response-secret",
        `Set-Cookie` = "session=cookie-secret; Secure",
        `x-custom-detail` = "token=custom-secret&status=visible"
      )
    )
  )

  expect_identical(result[["value"]], 42L)
  expect_identical(
    attr(result, "kusto_auxiliary_tables")[["QueryProperties"]][["Key"]],
    "best_effort_warning"
  )
  expect_identical(
    attr(result, "kusto_completion")[["Warnings"]][[1L]],
    "Some shards were unavailable"
  )
  expect_identical(attr(result, "kusto_request_id"), "request-id")
  expect_identical(attr(result, "kusto_activity_id"), "activity-id")
  expect_identical(attr(result, "kusto_raw_frames"), frames)
  headers <- attr(result, "kusto_response_headers")
  expect_identical(headers[["x-ms-request-id"]], "request-id")
  expect_identical(headers[["Authorization"]], "<redacted>")
  expect_identical(headers[["Set-Cookie"]], "<redacted>")
  expect_match(headers[["x-custom-detail"]], "<redacted>", fixed = TRUE)
  expect_false(grepl("custom-secret", headers[["x-custom-detail"]], fixed = TRUE))
  expect_null(attr(kusto_parse_response(frames), "kusto_raw_frames"))
})

test_that("inline Kusto errors are separated from data before conversion", {
  errors <- list(list(
    code = "E_QUERY_RESULT_SET_TOO_LARGE",
    message = "truncated"
  ))
  for (width in c(1L, 2L)) {
    for (progressive in c(FALSE, TRUE)) {
      table <- list(
        FrameType = if (progressive) "TableHeader" else "DataTable",
        TableId = 0L,
        TableKind = "PrimaryResult",
        TableName = "PrimaryResult",
        Columns = lapply(seq_len(width), function(i) {
          list(ColumnName = paste0("value", i), ColumnType = "int")
        })
      )
      rows <- list(as.list(seq_len(width)), list(OneApiErrors = errors))
      frames <- list(list(
        FrameType = "DataSetHeader",
        Version = "v2.0",
        IsProgressive = progressive
      ))
      if (progressive) {
        frames <- c(
          frames,
          list(
            table,
            list(
              FrameType = "TableFragment",
              TableId = 0L,
              TableFragmentType = "DataAppend",
              Rows = rows
            ),
            list(FrameType = "TableCompletion", TableId = 0L, RowCount = 1L)
          )
        )
      } else {
        table[["Rows"]] <- rows
        frames <- c(frames, list(table))
      }
      frames <- c(frames, list(kusto_test_completion(TRUE)))
      error <- rlang::catch_cnd(kusto_parse_response(
        frames,
        retain_raw_frames = TRUE
      ))
      expect_s3_class(error, "fabric_kql_partial_error")
      expect_identical(error[["partial_data"]][["value1"]], 1L)
      expect_identical(error[["completion"]][["OneApiErrors"]], errors)
      expect_identical(error[["raw_frames"]], frames)
    }
  }
})

test_that("Kusto deferred failures retain partial rows even with a clean final frame", {
  header <- list(FrameType = "DataSetHeader", Version = "v2.0", IsProgressive = FALSE)
  data <- list(
    FrameType = "DataTable", TableId = 0L, TableKind = "PrimaryResult",
    TableName = "QueryStatus", Columns = list(list(ColumnName = "Severity", ColumnType = "int")),
    Rows = list(list(1L))
  )
  status <- list(
    FrameType = "DataTable", TableId = 1L, TableKind = "QueryCompletionInformation",
    TableName = "QueryCompletionInformation",
    Columns = list(
      list(ColumnName = "StatusDescription", ColumnType = "string"),
      list(ColumnName = "Severity", ColumnType = "int")
    ),
    Rows = list(list("warning", 3L), list("one shard failed", 2L))
  )
  frames <- function() list(header, data, status, kusto_test_completion())
  for (severity in 0:2) {
    status[["Rows"]][[2L]][[2L]] <- severity
    error <- rlang::catch_cnd(kusto_parse_response(frames(), retain_raw_frames = TRUE))
    expect_s3_class(error, "fabric_kql_partial_error")
    expect_match(conditionMessage(error), "one shard failed")
    expect_identical(error[["partial_data"]][["Severity"]], 1L)
    expect_identical(error[["raw_frames"]], frames())
    expect_true(error[["completion"]][["HasErrors"]])
  }
  status[["TableKind"]] <- "QueryProperties"
  status[["TableName"]] <- "QueryStatus"
  expect_error(kusto_parse_response(frames()), class = "fabric_kql_partial_error")
  status[["Rows"]] <- list(list("warning", 3L))
  expect_identical(kusto_parse_response(frames())[["Severity"]], 1L)
  status[["Rows"]] <- list(list("unknown", NULL))
  expect_error(kusto_parse_response(frames()), class = "fabric_kql_protocol_error")
  status[["TableName"]] <- "Trace"
  status[["Rows"]] <- list(list("trace", 1L))
  expect_identical(kusto_parse_response(frames())[["Severity"]], 1L)
  status[["TableKind"]] <- "QueryCompletionInformation"
  status[["Columns"]] <- data[["Columns"]]
  status[["Rows"]] <- list(list(1L))
  expect_error(kusto_parse_response(frames()), "Kusto reported a partial query failure")
  status[["Columns"]] <- list(list(ColumnName = "Payload", ColumnType = "dynamic"))
  status[["Rows"]] <- list(list(list(Count = 1L)))
  expect_identical(kusto_parse_response(frames())[["Severity"]], 1L)
})

test_that("Kusto partial failures retain returned data and diagnostics", {
  frames <- list(
    list(FrameType = "DataSetHeader", Version = "v2.0", IsProgressive = FALSE),
    list(
      FrameType = "DataTable",
      TableId = 0L,
      TableKind = "PrimaryResult",
      TableName = "PrimaryResult",
      Columns = list(list(ColumnName = "value", ColumnType = "int")),
      Rows = list(list(42L))
    ),
    kusto_test_completion(
      TRUE,
      list(list(code = "PartialError", message = "one shard failed"))
    )
  )
  metadata <- list(
    request_id = "request-id",
    activity_id = "activity-id",
    response_headers = list(
      `x-ms-request-id` = "request-id",
      Authorization = "Bearer partial-secret",
      `Set-Cookie` = "session=partial-cookie-secret",
      `x-custom-detail` = "token=partial-custom-secret"
    )
  )
  error <- rlang::catch_cnd(kusto_parse_response(frames, metadata = metadata))
  retained_error <- rlang::catch_cnd(kusto_parse_response(
    frames,
    retain_raw_frames = TRUE,
    metadata = metadata
  ))

  expect_s3_class(error, "fabric_kql_partial_error")
  expect_identical(error[["partial_data"]][["value"]], 42L)
  expect_null(error[["raw_frames"]])
  expect_identical(error[["request_id"]], "request-id")
  expect_identical(error[["activity_id"]], "activity-id")
  error_headers <- attr(error[["partial_data"]], "kusto_response_headers")
  expect_identical(error_headers[["x-ms-request-id"]], "request-id")
  expect_identical(error_headers[["Authorization"]], "<redacted>")
  expect_identical(error_headers[["Set-Cookie"]], "<redacted>")
  expect_false(grepl(
    "partial-custom-secret",
    error_headers[["x-custom-detail"]],
    fixed = TRUE
  ))
  expect_s3_class(retained_error, "fabric_kql_partial_error")
  expect_identical(retained_error[["raw_frames"]], frames)
})

test_that("Kusto v2 parser rejects malformed envelopes and rows", {
  header <- list(
    FrameType = "DataSetHeader",
    Version = "v2.0",
    IsProgressive = FALSE
  )
  table <- list(
    FrameType = "DataTable",
    TableId = 0L,
    TableKind = "PrimaryResult",
    TableName = "PrimaryResult",
    Columns = list(
      list(ColumnName = "a", ColumnType = "int"),
      list(ColumnName = "b", ColumnType = "string")
    ),
    Rows = list(list(1L, "one"))
  )
  completion <- kusto_test_completion()

  expect_error(
    kusto_parse_response(list(table, header, completion)),
    "DataSetHeader must be the first",
    fixed = TRUE
  )
  expect_error(
    kusto_parse_response(list(header, completion, table)),
    "DataSetCompletion must be the final",
    fixed = TRUE
  )
  missing_has_errors <- completion
  missing_has_errors[["HasErrors"]] <- NULL
  expect_error(
    kusto_parse_response(list(header, table, missing_has_errors)),
    "HasErrors must be true or false",
    fixed = TRUE
  )

  long_row <- table
  long_row[["Rows"]] <- list(list(1L, "one", "extra"))
  expect_error(
    kusto_parse_response(list(header, long_row, completion)),
    "row width must equal the declared 2 columns",
    fixed = TRUE
  )
  short_row <- table
  short_row[["Rows"]] <- list(list(1L))
  expect_error(
    kusto_parse_response(list(header, short_row, completion)),
    "row width must equal the declared 2 columns",
    fixed = TRUE
  )
})

test_that("Kusto v2 parser validates progressive transitions", {
  header <- list(
    FrameType = "DataSetHeader",
    Version = "v2.0",
    IsProgressive = TRUE
  )
  table_header <- list(
    FrameType = "TableHeader",
    TableId = 4L,
    TableKind = "PrimaryResult",
    TableName = "Progressive",
    Columns = list(list(ColumnName = "value", ColumnType = "int"))
  )
  fragment <- list(
    FrameType = "TableFragment",
    TableId = 4L,
    FieldCount = 1L,
    TableFragmentType = "DataAppend",
    Rows = list(list(1L))
  )
  table_completion <- list(
    FrameType = "TableCompletion",
    TableId = 4L,
    RowCount = 1L
  )
  completion <- kusto_test_completion()

  named <- fragment
  named[["Rows"]] <- list(list(value = 1L))
  expect_error(
    kusto_parse_response(list(header, table_header, named, table_completion, completion)),
    "each row must be an array"
  )
  table <- table_header
  table[["FrameType"]] <- "DataTable"
  table[["Columns"]][[2L]] <- list(ColumnName = "second", ColumnType = "int")
  table[["Rows"]] <- list(list(second = 2L, value = 1L))
  expect_error(kusto_parse_response(list(header, table, completion)), "each row must be an array")

  inferred <- lapply(
    list(header, table_header, fragment, list(TableId = 4L, TableProgress = 90),
         table_completion, completion),
    function(frame) frame[setdiff(names(frame), "FrameType")]
  )
  result <- kusto_parse_response(inferred, retain_raw_frames = TRUE)
  expect_identical(result[["value"]], 1L)
  expect_identical(attr(result, "kusto_raw_frames"), inferred)
  for (unknown in list("FutureTable", NA_character_, 1L, NULL)) {
    bad <- list(FrameType = unknown, Rows = list(list(42L)))
    expect_error(
      kusto_parse_response(list(header, bad, completion)),
      class = "fabric_kql_protocol_error"
    )
  }

  wrong_fields <- fragment
  wrong_fields[["FieldCount"]] <- 2L
  expect_error(
    kusto_parse_response(list(
      header,
      table_header,
      wrong_fields,
      table_completion,
      completion
    )),
    "FieldCount does not match",
    fixed = TRUE
  )
  bad_operation <- fragment
  bad_operation[["TableFragmentType"]] <- "DataMerge"
  expect_error(
    kusto_parse_response(list(
      header,
      table_header,
      bad_operation,
      table_completion,
      completion
    )),
    "DataAppend or DataReplace",
    fixed = TRUE
  )
  expect_error(
    kusto_parse_response(list(header, table_header, fragment, completion)),
    "missing TableCompletion",
    fixed = TRUE
  )
  wrong_rows <- table_completion
  wrong_rows[["RowCount"]] <- 2L
  expect_error(
    kusto_parse_response(list(
      header,
      table_header,
      fragment,
      wrong_rows,
      completion
    )),
    "contains 1 rows",
    fixed = TRUE
  )
  expect_error(
    kusto_parse_response(list(
      header,
      table_header,
      fragment,
      table_completion,
      fragment,
      completion
    )),
    "after TableCompletion",
    fixed = TRUE
  )
})

test_that("fabric_kql_query validates query, timeout, and discovery types", {
  expect_error(
    fabric_kql_query(
      "https://cluster.kusto.fabric.microsoft.com",
      query = "",
      database = "Events",
      token = "token"
    ),
    "query must",
    fixed = TRUE
  )
  expect_error(
    fabric_kql_query(
      "https://cluster.kusto.fabric.microsoft.com",
      query = "print 1",
      database = "Events",
      timeout = 0,
      token = "token"
    ),
    "timeout",
    fixed = TRUE
  )
  expect_error(
    fabric_kql_query(
      "https://cluster.kusto.fabric.microsoft.com",
      query = "print 1",
      database = "Events",
      retain_raw_frames = NA,
      token = "token"
    ),
    "retain_raw_frames must be TRUE or FALSE",
    fixed = TRUE
  )
  expect_error(
    fabric_kql_query(
      list(
        id = "lakehouse-id",
        type = "Lakehouse",
        query_service_uri = "https://cluster.kusto.fabric.microsoft.com"
      ),
      query = "print 1",
      database = "Events",
      token = "token"
    ),
    "Eventhouse or KQLDatabase",
    fixed = TRUE
  )
})
test_that("dynamic cells retain their decoded JSON types", {
  values <- list(
    "123",
    "true",
    "null",
    "[1,2]",
    "{\"a\":1}",
    list(1L, 2L),
    NULL,
    TRUE,
    123L
  )
  expect_identical(kusto_convert_column(values, "dynamic"), values)
})
test_that("Kusto long JSON numbers retain exact integer formatting", {
  values <- jsonlite::fromJSON(
    "[10000000000,10000000001,1000000000000001,-1000000000000001,9007199254740991,null]",
    simplifyVector = FALSE,
    bigint_as_char = TRUE
  )
  expect_identical(
    as.character(kusto_integer_column(values, "long")),
    c(
      "10000000000",
      "10000000001",
      "1000000000000001",
      "-1000000000000001",
      "9007199254740991",
      NA_character_
    )
  )
})
