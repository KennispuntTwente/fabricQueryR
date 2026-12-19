test_that("Fabric items preserve discovery fields and legacy records", {
  record <- list(
    id = "11111111-1111-4111-8111-111111111111",
    workspaceId = "22222222-2222-4222-8222-222222222222",
    displayName = "Sales Lake",
    type = "Lakehouse",
    properties = list(defaultSchema = "dbo"),
    print = "service-field"
  )
  item <- fabric_r6_record(
    record,
    legacy_class = c("fabric_item", "list")
  )

  expect_s3_class(item, "FabricLakehouse")
  expect_identical(item[["id"]], record[["id"]])
  expect_identical(item[["properties"]], record[["properties"]])
  expect_identical(item[["get"]]("print"), "service-field")
  expect_identical(item[["get"]]("missing", "fallback"), "fallback")
  expect_identical(
    item[["as_list"]](),
    structure(
      record,
      class = c("fabric_item", "list")
    )
  )
  expect_identical(as.list(item), item[["as_list"]]())
  expect_setequal(names(item), names(record))
  expect_identical(length(item), length(record))
  expect_identical(bindingIsActive("id", item), TRUE)
})

test_that("R6 records validate construction, access, and method arguments", {
  invalid_record <- rlang::catch_cnd(
    FabricItem[["new"]](
      record = "not-a-record",
      legacy_class = c("fabric_item", "list")
    )
  )
  expect_match(conditionMessage(invalid_record), "one named Fabric record")

  invalid_class <- rlang::catch_cnd(
    FabricItem[["new"]](record = list(id = "item-id"), legacy_class = character())
  )
  expect_match(conditionMessage(invalid_class), "non-empty class names")

  invalid_credential <- rlang::catch_cnd(
    FabricItem[["new"]](
      record = list(id = "item-id"),
      legacy_class = c("fabric_item", "list"),
      credential = "token"
    )
  )
  expect_match(
    conditionMessage(invalid_credential),
    "internal Fabric credential"
  )

  item <- r6_test_record("Environment")
  read_only <- rlang::catch_cnd({
    item[["id"]] <- "replacement"
  })
  expect_s3_class(read_only, "fabric_r6_read_only_error")
  expect_identical(item[["id"]], "11111111-1111-4111-8111-111111111111")

  invalid_name <- rlang::catch_cnd(item[["get"]](character()))
  expect_match(conditionMessage(invalid_name), "one non-empty field name")

  unnamed <- rlang::catch_cnd(item[["details"]](1))
  expect_match(conditionMessage(unnamed), "must be named")
  duplicate <- rlang::catch_cnd(item[["details"]](item = "replacement"))
  expect_s3_class(duplicate, "fabric_r6_argument_error")

  workspace <- r6_test_record("Workspace")
  list_output <- rlang::catch_cnd(workspace[["items"]](output = "list"))
  expect_s3_class(list_output, "fabric_r6_argument_error")

  no_workspace <- fabric_r6_record(
    list(id = "item-id", displayName = "orphan", type = "Environment"),
    legacy_class = c("fabric_item", "list")
  )
  missing_context <- rlang::catch_cnd(no_workspace[["details"]]())
  expect_s3_class(missing_context, "fabric_r6_context_error")

  output <- capture.output(print(item))
  expect_match(paste(output, collapse = "\n"), "Fabric Item")
  expect_match(paste(output, collapse = "\n"), "Environment")
})

test_that("Fabric item factories select actionable R6 subclasses", {
  make <- function(type) {
    fabric_r6_record(
      list(
        id = "11111111-1111-4111-8111-111111111111",
        workspaceId = "22222222-2222-4222-8222-222222222222",
        displayName = type,
        type = type
      ),
      legacy_class = c("fabric_item", "list")
    )
  }

  for (index in seq_len(nrow(typed_discovery_support))) {
    expect_s3_class(
      make(typed_discovery_support[["type"]][[index]]),
      typed_discovery_support[["r6_class"]][[index]]
    )
  }
  for (type in c(
    "Report",
    "Eventstream",
    "MLModel",
    "CopyJob",
    "KQLDashboard",
    "Ontology"
  )) {
    item <- make(type)
    expect_identical(class(item)[[1L]], "FabricItem")
    expect_null(fabric_item_route(type))
  }
  expect_s3_class(
    fabric_r6_record(
      list(id = "11111111-1111-4111-8111-111111111111", type = NA_character_),
      legacy_class = c("fabric_item", "list")
    ),
    "FabricItem"
  )

  workspace <- fabric_r6_record(
    list(
      id = "22222222-2222-4222-8222-222222222222",
      displayName = "Analytics",
      type = "Workspace"
    ),
    legacy_class = c("fabric_workspace", "list")
  )
  expect_s3_class(workspace, "FabricWorkspace")
})

test_that("serialized R6 records omit discovery credentials", {
  credential <- fabric_credential(
    "tenant",
    "client",
    auth_args = list(password = "synthetic-client-secret")
  )
  environment(credential[["provider"]])[["cache"]][["synthetic"]] <- list(
    access_token = "synthetic-cached-token"
  )
  for (auth in list(
    credential,
    fabric_credential(token = "synthetic-bearer-token")
  )) {
    for (type in c("Workspace", "Lakehouse")) {
      item <- r6_test_record(type, auth)
      bytes <- serialize(item, NULL, ascii = TRUE)
      for (secret in c(
        "synthetic-client-secret",
        "synthetic-cached-token",
        "synthetic-bearer-token"
      )) {
        expect_identical(grepl(secret, rawToChar(bytes), fixed = TRUE), FALSE)
      }
      copy <- unserialize(bytes)
      expect_identical(copy[["as_list"]](), item[["as_list"]]())
      expect_null(copy[[".__enclos_env__"]][["private"]][["credential"]]())
    }
  }
})

test_that("R6 records pass through the shared discovery adapter", {
  item <- fabric_r6_record(
    list(
      id = "11111111-1111-4111-8111-111111111111",
      workspaceId = "22222222-2222-4222-8222-222222222222",
      displayName = "Sales Lake",
      type = "Lakehouse"
    ),
    legacy_class = c("fabric_item", "list")
  )

  expect_identical(fabric_as_record(item), item[["as_list"]]())
  expect_identical(fabric_record_value(item, "displayName"), "Sales Lake")
})

test_that("actionable R6 records resolve through existing target adapters", {
  warehouse <- fabric_r6_record(
    list(
      id = "11111111-1111-4111-8111-111111111111",
      workspaceId = "22222222-2222-4222-8222-222222222222",
      displayName = "Sales Warehouse",
      type = "Warehouse",
      sql_server = "sales.datawarehouse.fabric.microsoft.com"
    ),
    legacy_class = c("fabric_item", "list")
  )
  info <- warehouse[["sql_connection_info"]]()
  expect_equal(info[["server"]], "sales.datawarehouse.fabric.microsoft.com")
  expect_equal(info[["database"]], "Sales Warehouse")
  expect_equal(info[["target_type"]], "warehouse")

  database <- fabric_r6_record(
    list(
      id = "33333333-3333-4333-8333-333333333333",
      workspaceId = "22222222-2222-4222-8222-222222222222",
      displayName = "Telemetry",
      type = "KQLDatabase",
      query_service_uri = "https://query.kusto.fabric.microsoft.com"
    ),
    legacy_class = c("fabric_item", "list")
  )
  kql_target <- kusto_resolve_target(database)
  expect_equal(
    kql_target[["url"]],
    "https://query.kusto.fabric.microsoft.com/v2/rest/query"
  )
  expect_equal(kql_target[["database"]], "Telemetry")

  api <- fabric_r6_record(
    list(
      id = "44444444-4444-4444-8444-444444444444",
      workspaceId = "22222222-2222-4222-8222-222222222222",
      displayName = "Products API",
      type = "GraphQLApi",
      graphql_endpoint = paste0(
        "https://api.fabric.microsoft.com/v1/workspaces/",
        "22222222-2222-4222-8222-222222222222/graphqlapis/",
        "44444444-4444-4444-8444-444444444444/graphql"
      )
    ),
    legacy_class = c("fabric_item", "list")
  )
  expect_equal(graphql_resolve_endpoint(api), api[["graphql_endpoint"]])
})

test_that("Lakehouse methods delegate identity and discovery credentials", {
  calls <- new.env(parent = emptyenv())
  local_mocked_bindings(
    fabric_lakehouse_read_table = function(
      lakehouse,
      table,
      limit = NULL,
      token = NULL,
      ...
    ) {
      calls[["read"]] <- list(
        lakehouse = lakehouse,
        table = table,
        limit = limit,
        token = token
      )
      "read-result"
    },
    fabric_livy_session = function(livy_url, token = NULL, ...) {
      calls[["livy"]] <- list(livy_url = livy_url, token = token)
      "session-result"
    },
    fabric_onelake_shortcut_get = function(
      item,
      path,
      name,
      token = NULL,
      ...
    ) {
      calls[["shortcut"]] <- list(
        item = item,
        path = path,
        name = name,
        token = token
      )
      "shortcut-result"
    }
  )
  credential <- fabric_credential(token = "discovery-token")
  item <- fabric_r6_record(
    list(
      id = "11111111-1111-4111-8111-111111111111",
      workspaceId = "22222222-2222-4222-8222-222222222222",
      displayName = "Sales Lake",
      type = "Lakehouse",
      livy_url = "https://api.fabric.test/livy"
    ),
    legacy_class = c("fabric_item", "list"),
    credential = credential
  )

  expect_identical(item[["read_table"]]("orders", limit = 5), "read-result")
  expect_identical(calls[["read"]][["lakehouse"]], item)
  expect_identical(calls[["read"]][["table"]], "orders")
  expect_identical(calls[["read"]][["limit"]], 5)
  expect_s3_class(calls[["read"]][["token"]], "fabric_credential")

  expect_identical(item[["livy_session"]](), "session-result")
  expect_identical(calls[["livy"]][["livy_url"]], item)
  expect_s3_class(calls[["livy"]][["token"]], "fabric_credential")

  expect_identical(
    item[["shortcut"]]("Files", "orders"),
    "shortcut-result"
  )
  expect_identical(calls[["shortcut"]][["item"]], item)
  expect_identical(calls[["shortcut"]][["path"]], "Files")
  expect_identical(calls[["shortcut"]][["name"]], "orders")
  expect_s3_class(calls[["shortcut"]][["token"]], "fabric_credential")

  item[["read_table"]]("orders", token = "override-token")
  expect_identical(calls[["read"]][["token"]], "override-token")
})

test_that("Lakehouse Livy methods accept copied endpoints and keep credentials", {
  credential <- fabric_credential(token = "discovery-token")
  endpoint <- "https://api.fabric.microsoft.com/v1/copied/livy/sessions"
  requests <- list()
  closed <- character()
  local_mocked_bindings(
    fabric_livy_json = function(method, url, credential, ...) {
      requests[[length(requests) + 1L]] <<- list(
        method = method,
        url = url,
        credential = credential
      )
      if (grepl("/statements", url, fixed = TRUE)) {
        return(list(
          id = 0L,
          state = "available",
          output = list(status = "ok", data = list("text/plain" = "3"))
        ))
      }
      list(id = 1L, state = "idle")
    },
    fabric_livy_ok = function(method, url, ...) {
      expect_identical(method, "DELETE")
      closed <<- c(closed, url)
      TRUE
    }
  )

  for (has_endpoint in c(FALSE, TRUE)) {
    record <- r6_test_record()[["as_list"]]()
    if (has_endpoint) {
      record[["livy_url"]] <- "https://api.fabric.microsoft.com/v1/old/livy/sessions"
    }
    lakehouse <- fabric_r6_record(record, class(record), credential)
    result <- lakehouse[["livy_query"]](
      kind = "pyspark",
      code = "print(1 + 2)",
      livy_url = endpoint,
      verbose = FALSE
    )
    expect_identical(result[["output"]][["parsed"]], "3")
    session <- lakehouse[["livy_session"]](livy_url = endpoint, verbose = FALSE)
    batch <- lakehouse[["livy_batch_submit"]](
      file = livy_test_application_uri,
      livy_url = endpoint,
      verbose = FALSE
    )
    expect_identical(session[["url"]], paste0(endpoint, "/1"))
    expect_identical(batch[["url"]], sub("/sessions$", "/batches/1", endpoint))
    expect_identical(lakehouse[["as_list"]](), record)
  }
  expect_identical(closed, rep(paste0(endpoint, "/1"), 2L))
  for (request in requests) {
    expect_true(startsWith(request[["url"]], sub("/sessions$", "/", endpoint)))
    expect_identical(
      fabric_get_token(request[["credential"]], .fabric_audience[["fabric"]]),
      "discovery-token"
    )
  }
})

test_that("SQL item subclasses delegate common and workload-specific methods", {
  calls <- new.env(parent = emptyenv())
  local_mocked_bindings(
    fabric_sql_query = function(server, sql, token = NULL, ...) {
      calls[["sql"]] <- list(server = server, sql = sql, token = token)
      "sql-result"
    },
    fabric_warehouse_read_table = function(
      warehouse,
      table,
      token = NULL,
      ...
    ) {
      calls[["warehouse"]] <- list(
        warehouse = warehouse,
        table = table,
        token = token
      )
      "warehouse-result"
    },
    fabric_mirrored_database_tables = function(
      mirrored_database,
      token = NULL,
      ...
    ) {
      calls[["mirrored"]] <- list(
        mirrored_database = mirrored_database,
        token = token
      )
      "mirrored-result"
    }
  )
  credential <- fabric_credential(token = "discovery-token")
  make <- function(type) {
    fabric_r6_record(
      list(
        id = "11111111-1111-4111-8111-111111111111",
        workspaceId = "22222222-2222-4222-8222-222222222222",
        displayName = type,
        type = type
      ),
      legacy_class = c("fabric_item", "list"),
      credential = credential
    )
  }
  warehouse <- make("Warehouse")
  mirrored <- make("MirroredDatabase")
  sql_database <- make("SQLDatabase")

  expect_identical(sql_database[["sql_query"]]("SELECT 1"), "sql-result")
  expect_identical(calls[["sql"]][["server"]], sql_database)
  expect_identical(calls[["sql"]][["sql"]], "SELECT 1")
  expect_s3_class(calls[["sql"]][["token"]], "fabric_credential")

  expect_identical(warehouse[["read_table"]]("orders"), "warehouse-result")
  expect_identical(calls[["warehouse"]][["warehouse"]], warehouse)
  expect_identical(calls[["warehouse"]][["table"]], "orders")
  expect_s3_class(calls[["warehouse"]][["token"]], "fabric_credential")

  expect_identical(mirrored[["tables"]](), "mirrored-result")
  expect_identical(calls[["mirrored"]][["mirrored_database"]], mirrored)
  expect_s3_class(calls[["mirrored"]][["token"]], "fabric_credential")
})

test_that("KQL and GraphQL subclasses delegate query workflows", {
  calls <- new.env(parent = emptyenv())
  local_mocked_bindings(
    fabric_kql_query = function(cluster, query, token = NULL, ...) {
      calls[["kql"]] <- list(cluster = cluster, query = query, token = token)
      "kql-result"
    },
    fabric_kql_ingest = function(
      cluster,
      table,
      sources,
      format,
      token = NULL,
      ...
    ) {
      calls[["ingest"]] <- list(
        cluster = cluster,
        table = table,
        sources = sources,
        format = format,
        token = token
      )
      "ingest-result"
    },
    fabric_graphql_query = function(api, query, token = NULL, ...) {
      calls[["graphql"]] <- list(api = api, query = query, token = token)
      "graphql-result"
    }
  )
  credential <- fabric_credential(token = "discovery-token")
  make <- function(type) {
    fabric_r6_record(
      list(
        id = "11111111-1111-4111-8111-111111111111",
        workspaceId = "22222222-2222-4222-8222-222222222222",
        displayName = type,
        type = type
      ),
      legacy_class = c("fabric_item", "list"),
      credential = credential
    )
  }
  database <- make("KQLDatabase")
  api <- make("GraphQLApi")

  expect_identical(database[["query"]]("StormEvents | take 5"), "kql-result")
  expect_identical(calls[["kql"]][["cluster"]], database)
  expect_identical(calls[["kql"]][["query"]], "StormEvents | take 5")
  expect_s3_class(calls[["kql"]][["token"]], "fabric_credential")

  expect_identical(
    database[["ingest"]]("events", "https://data.test/events.csv", "csv"),
    "ingest-result"
  )
  expect_identical(calls[["ingest"]][["cluster"]], database)
  expect_identical(calls[["ingest"]][["table"]], "events")
  expect_identical(calls[["ingest"]][["format"]], "csv")
  expect_s3_class(calls[["ingest"]][["token"]], "fabric_credential")

  expect_identical(api[["query"]]("{ products { id } }"), "graphql-result")
  expect_identical(calls[["graphql"]][["api"]], api)
  expect_identical(calls[["graphql"]][["query"]], "{ products { id } }")
  expect_s3_class(calls[["graphql"]][["token"]], "fabric_credential")
})

test_that("Workspace methods keep R6 output through discovery chains", {
  calls <- list()
  local_mocked_bindings(
    .httr2_collection = function(url, credential, audience, ...) {
      calls[[length(calls) + 1L]] <<- list(
        url = url,
        credential = credential,
        audience = audience
      )
      list()
    }
  )
  workspace <- fabric_r6_record(
    list(
      id = "22222222-2222-4222-8222-222222222222",
      displayName = "Analytics",
      type = "Workspace"
    ),
    legacy_class = c("fabric_workspace", "list"),
    credential = fabric_credential(token = "discovery-token"),
    api_base = "https://highapi.fabric.microsoft.us"
  )

  expect_length(workspace[["lakehouses"]](detail = FALSE), 0L)
  expect_length(workspace[["warehouses"]](detail = FALSE), 0L)
  expect_length(
    workspace[["lakehouses"]](
      detail = FALSE,
      api_base = "https://fabric.example"
    ),
    0L
  )

  expect_length(calls, 3L)
  expect_true(all(vapply(
    calls,
    function(call) inherits(call[["credential"]], "fabric_credential"),
    logical(1)
  )))
  expect_true(all(vapply(
    calls,
    function(call) identical(call[["audience"]], .fabric_audience[["fabric"]]),
    logical(1)
  )))
  expect_match(
    calls[[1L]][["url"]],
    "https://highapi.fabric.microsoft.us/v1/workspaces/",
    fixed = TRUE
  )
  expect_match(
    calls[[2L]][["url"]],
    "https://highapi.fabric.microsoft.us/v1/workspaces/",
    fixed = TRUE
  )
  expect_match(
    calls[[3L]][["url"]],
    "https://fabric.example/v1/workspaces/",
    fixed = TRUE
  )
})

test_that("Item detail methods retain the Fabric API discovery origin", {
  calls <- new.env(parent = emptyenv())
  local_mocked_bindings(
    fabric_item = function(
      workspace,
      item,
      token = NULL,
      api_base = .fabric_api_base,
      output = "list",
      ...
    ) {
      calls[["details"]] <- list(
        workspace = workspace,
        item = item,
        token = token,
        api_base = api_base,
        output = output
      )
      "details-result"
    }
  )
  item <- fabric_r6_record(
    list(
      id = "11111111-1111-4111-8111-111111111111",
      workspaceId = "22222222-2222-4222-8222-222222222222",
      displayName = "Sales Lake",
      type = "Lakehouse"
    ),
    legacy_class = c("fabric_item", "list"),
    credential = fabric_credential(token = "discovery-token"),
    api_base = "https://highapi.fabric.microsoft.us/v1"
  )

  expect_identical(item[["details"]](), "details-result")
  expect_identical(
    calls[["details"]][["workspace"]][["id"]],
    "22222222-2222-4222-8222-222222222222"
  )
  expect_identical(calls[["details"]][["item"]], item[["id"]])
  expect_identical(
    calls[["details"]][["api_base"]],
    "https://highapi.fabric.microsoft.us/v1"
  )
  expect_identical(calls[["details"]][["output"]], "r6")
  expect_s3_class(calls[["details"]][["token"]], "fabric_credential")
})

test_that("Semantic-model and job methods delegate to public functions", {
  calls <- new.env(parent = emptyenv())
  local_mocked_bindings(
    fabric_pbi_dax_query = function(connstr, dax, token = NULL, ...) {
      calls[["dax"]] <- list(connstr = connstr, dax = dax, token = token)
      "dax-result"
    },
    fabric_job_run = function(item, token = NULL, ...) {
      calls[["job"]] <- list(item = item, token = token)
      "job-result"
    }
  )
  credential <- fabric_credential(token = "discovery-token")
  model <- fabric_r6_record(
    list(
      id = "11111111-1111-4111-8111-111111111111",
      workspaceId = "22222222-2222-4222-8222-222222222222",
      displayName = "Sales Model",
      type = "SemanticModel"
    ),
    legacy_class = c("fabric_item", "list"),
    credential = credential
  )
  notebook <- fabric_r6_record(
    list(
      id = "33333333-3333-4333-8333-333333333333",
      workspaceId = "22222222-2222-4222-8222-222222222222",
      displayName = "Load Sales",
      type = "Notebook"
    ),
    legacy_class = c("fabric_item", "list"),
    credential = credential
  )

  expect_identical(model[["dax_query"]]("EVALUATE ROW(\"x\", 1)"), "dax-result")
  expect_identical(calls[["dax"]][["connstr"]], model)
  expect_s3_class(calls[["dax"]][["token"]], "fabric_credential")
  expect_identical(notebook[["run"]](), "job-result")
  expect_identical(calls[["job"]][["item"]], notebook)
  expect_s3_class(calls[["job"]][["token"]], "fabric_credential")
})

test_that("Semantic-model methods use the Power BI API base", {
  requests <- list()
  refresh_id <- "33333333-3333-4333-8333-333333333333"
  local_mocked_bindings(
    .httr2_perform = function(req, ...) {
      requests[[length(requests) + 1L]] <<- req
      method <- req[["method"]] %||% if (!is.null(req[["body"]])) "POST" else "GET"
      response <- if (grepl("/executeQueries$", req[["url"]])) {
        list(
          status = 200L,
          headers = list(`content-type` = "application/json"),
          body = '{"results":[{"tables":[{"rows":[{"[x]":1}]}]}]}'
        )
      } else if (identical(method, "POST")) {
        list(
          status = 202L,
          headers = list(RequestId = refresh_id),
          body = ""
        )
      } else if (identical(method, "DELETE")) {
        list(status = 202L, headers = list(), body = "")
      } else if (grepl(paste0("/refreshes/", refresh_id, "$"), req[["url"]])) {
        list(
          status = 200L,
          headers = list(`content-type` = "application/json"),
          body = paste0(
            '{"requestId":"',
            refresh_id,
            '","status":"Completed"}'
          )
        )
      } else {
        list(
          status = 200L,
          headers = list(`content-type` = "application/json"),
          body = paste0(
            '{"value":[{"requestId":"',
            refresh_id,
            '","refreshType":"ViaEnhancedApi",',
            '"status":"Completed"}]}'
          )
        )
      }
      httr2::new_response(
        method = method,
        url = req[["url"]],
        status_code = response[["status"]],
        headers = response[["headers"]],
        body = charToRaw(response[["body"]]),
        request = req
      )
    }
  )
  model <- fabric_r6_record(
    list(
      id = "11111111-1111-4111-8111-111111111111",
      workspaceId = "22222222-2222-4222-8222-222222222222",
      displayName = "Sales Model",
      type = "SemanticModel"
    ),
    legacy_class = c("fabric_item", "list"),
    credential = fabric_credential(token = "discovery-token"),
    api_base = "https://api.fabric.microsoft.com/v1"
  )

  expect_equal(model[["dax_query"]]("EVALUATE ROW(\"x\", 1)")[["[x]"]], 1L)
  expect_s3_class(
    model[["refresh"]](principal_type = "service_principal"),
    "fabric_pbi_refresh"
  )
  expect_s3_class(model[["refresh_history"]](), "fabric_pbi_refresh_history")
  expect_s3_class(model[["refresh_status"]](refresh_id), "fabric_pbi_refresh_detail")
  expect_true(model[["refresh_cancel"]](refresh_id))

  urls <- vapply(requests, `[[`, character(1), "url")
  expect_true(all(startsWith(
    urls,
    "https://api.powerbi.com/v1.0/myorg/"
  )))
})

test_that("Discovery factories return R6 by default with an explicit list mode", {
  record <- list(
    id = "11111111-1111-4111-8111-111111111111",
    workspaceId = "22222222-2222-4222-8222-222222222222",
    displayName = "Sales Lake",
    type = "Lakehouse"
  )

  object <- fabric_item_list(list(record))[[1L]]
  legacy <- fabric_item_list(list(record), output = "list")[[1L]]
  expect_s3_class(legacy, "fabric_item")
  expect_s3_class(object, "FabricLakehouse")
  expect_identical(object[["as_list"]](), legacy)
})

test_that("R6 classes expose the complete supported method surface", {
  expected <- list(
    Lakehouse = c(
      "details",
      "sql_connection_info",
      "sql_connect",
      "sql_query",
      "sql_tables",
      "sql_views",
      "sql_read_table",
      "schemas",
      "table",
      "tables",
      "read_table",
      "read_delta_table",
      "load_table",
      "write_table",
      "livy_query",
      "livy_session",
      "livy_batch_submit",
      "onelake_list",
      "onelake_metadata",
      "onelake_read_file",
      "onelake_write_file",
      "onelake_download",
      "onelake_upload",
      "onelake_delete",
      "schema_exists",
      "table_exists",
      "shortcuts",
      "shortcut",
      "shortcut_create",
      "shortcuts_bulk_create",
      "shortcut_delete"
    ),
    Warehouse = c(
      "sql_connection_info",
      "sql_connect",
      "sql_query",
      "sql_tables",
      "sql_views",
      "sql_read_table",
      "schemas",
      "table",
      "tables",
      "read_table",
      "write_table",
      "read_delta_table"
    ),
    KQLDatabase = c(
      "query",
      "tables",
      "read_table",
      "ingest",
      "write_table",
      "export",
      "ingestion_status",
      "ingestion_wait"
    ),
    GraphQLApi = c("query", "schema", "paginate"),
    SemanticModel = c(
      "dax_query",
      "refresh",
      "refresh_history",
      "refresh_status",
      "refresh_wait",
      "refresh_cancel"
    ),
    Notebook = c(
      "run",
      "status",
      "wait",
      "cancel",
      "instances",
      "schedules",
      "schedule_create",
      "schedule_update",
      "schedule_delete"
    )
  )

  for (type in names(expected)) {
    object <- r6_test_record(type)
    expect_setequal(
      intersect(ls(object, all.names = TRUE), expected[[type]]),
      expected[[type]]
    )
  }
})

test_that("Workspace and generic item methods all delegate their context", {
  calls <- new.env(parent = emptyenv())
  mapping <- c(
    items = "fabric_items",
    item = "fabric_item",
    lakehouses = "fabric_lakehouses",
    warehouses = "fabric_warehouses",
    warehouse_snapshots = "fabric_warehouse_snapshots",
    mirrored_databases = "fabric_mirrored_databases",
    sql_databases = "fabric_sql_databases",
    semantic_models = "fabric_semantic_models",
    eventhouses = "fabric_eventhouses",
    kql_databases = "fabric_kql_databases",
    notebooks = "fabric_notebooks",
    data_pipelines = "fabric_data_pipelines",
    spark_job_definitions = "fabric_spark_job_definitions",
    environments = "fabric_environments",
    user_data_functions = "fabric_user_data_functions",
    graphql_apis = "fabric_graphql_apis",
    shortcut_cache_reset = "fabric_onelake_shortcut_cache_reset"
  )
  local_r6_method_mocks(unique(unname(mapping)), calls)
  workspace <- r6_test_record("Workspace")
  arguments <- list(item = list(item = "target"))

  for (method in names(mapping)) {
    call <- expect_r6_delegation(
      workspace,
      method,
      arguments[[method]] %||% list(),
      mapping[[method]],
      calls,
      "workspace"
    )
    if (!identical(method, "shortcut_cache_reset")) {
      expect_identical(call[["output"]], "r6", info = method)
    }
    if (identical(method, "user_data_functions")) {
      expect_false(call[["detail"]])
    }
  }

  item <- r6_test_record("Environment")
  call <- expect_r6_delegation(
    item,
    "details",
    list(),
    "fabric_item",
    calls
  )
  expect_identical(call[["item"]], item[["id"]])
  expect_identical(call[["workspace"]][["id"]], item[["workspaceId"]])
  expect_identical(call[["output"]], "r6")
})

test_that("Lakehouse methods all delegate their item identity", {
  calls <- new.env(parent = emptyenv())
  mapping <- c(
    sql_connection_info = "fabric_sql_connection_info",
    sql_connect = "fabric_sql_connect",
    sql_query = "fabric_sql_query",
    sql_tables = "fabric_sql_tables",
    sql_views = "fabric_sql_views",
    sql_read_table = "fabric_sql_read_table",
    schemas = "fabric_lakehouse_schemas",
    table = "fabric_lakehouse_table",
    tables = "fabric_lakehouse_tables",
    read_table = "fabric_lakehouse_read_table",
    read_delta_table = "fabric_onelake_read_delta_table",
    load_table = "fabric_lakehouse_load_table",
    write_table = "fabric_lakehouse_write_table",
    livy_query = "fabric_livy_query",
    livy_session = "fabric_livy_session",
    livy_batch_submit = "fabric_livy_batch_submit",
    onelake_list = "fabric_onelake_list",
    onelake_metadata = "fabric_onelake_metadata",
    onelake_read_file = "fabric_onelake_read_file",
    onelake_write_file = "fabric_onelake_write_file",
    onelake_download = "fabric_onelake_download",
    onelake_upload = "fabric_onelake_upload",
    onelake_delete = "fabric_onelake_delete",
    schema_exists = "fabric_onelake_schema_exists",
    table_exists = "fabric_onelake_table_exists",
    shortcuts = "fabric_onelake_shortcuts",
    shortcut = "fabric_onelake_shortcut_get",
    shortcut_create = "fabric_onelake_shortcut_create",
    shortcuts_bulk_create = "fabric_onelake_shortcuts_bulk_create",
    shortcut_delete = "fabric_onelake_shortcut_delete"
  )
  local_r6_method_mocks(unique(unname(mapping)), calls)
  lakehouse <- r6_test_record("Lakehouse")
  arguments <- list(
    sql_query = list(sql = "SELECT 1"),
    sql_read_table = list(table = "orders"),
    table = list(table = "orders"),
    read_table = list(table = "orders"),
    read_delta_table = list(table_path = "Tables/orders"),
    load_table = list(table = "orders", path = "Files/orders.csv"),
    write_table = list(table = "orders", data = data.frame(id = 1L)),
    livy_query = list(code = "1 + 1"),
    livy_batch_submit = list(file = "abfss://job.py"),
    onelake_read_file = list(path = "Files/orders.csv"),
    onelake_write_file = list(
      path = "Files/orders.csv",
      data = data.frame(id = 1L)
    ),
    onelake_download = list(path = "Files/orders.csv"),
    onelake_upload = list(path = "Files/orders.csv", source = charToRaw("x")),
    onelake_delete = list(path = "Files/orders.csv"),
    schema_exists = list(schema = "dbo"),
    table_exists = list(table = "orders"),
    shortcut = list(path = "Files", name = "orders"),
    shortcut_create = list(
      path = "Files",
      name = "orders",
      target = list(oneLake = list(path = "Files/source"))
    ),
    shortcuts_bulk_create = list(shortcuts = list(list(name = "orders"))),
    shortcut_delete = list(path = "Files", name = "orders")
  )
  context <- c(
    sql_connection_info = "server",
    sql_connect = "server",
    sql_query = "server",
    sql_tables = "server",
    sql_views = "server",
    sql_read_table = "server",
    schemas = "lakehouse",
    table = "lakehouse",
    tables = "lakehouse",
    read_table = "lakehouse",
    read_delta_table = "lakehouse_name",
    load_table = "lakehouse",
    write_table = "lakehouse",
    livy_query = "livy_url",
    livy_session = "livy_url",
    livy_batch_submit = "livy_url",
    onelake_list = "item",
    onelake_metadata = "item",
    onelake_read_file = "item",
    onelake_write_file = "item",
    onelake_download = "item",
    onelake_upload = "item",
    onelake_delete = "item",
    schema_exists = "item",
    table_exists = "item",
    shortcuts = "item",
    shortcut = "item",
    shortcut_create = "item",
    shortcuts_bulk_create = "item",
    shortcut_delete = "item"
  )

  for (method in names(mapping)) {
    call <- expect_r6_delegation(
      lakehouse,
      method,
      arguments[[method]] %||% list(),
      mapping[[method]],
      calls,
      context[[method]]
    )
    if (
      grepl(
        "^onelake_(list|metadata|read|write|download|upload|delete)$",
        method
      )
    ) {
      expect_identical(call[["workspace"]], lakehouse[["workspaceId"]], info = method)
    }
  }
})

test_that("Warehouse and mirrored methods all delegate their item identity", {
  calls <- new.env(parent = emptyenv())
  mapping <- c(
    schemas = "fabric_warehouse_schemas",
    table = "fabric_warehouse_table",
    tables = "fabric_warehouse_tables",
    read_table = "fabric_warehouse_read_table",
    write_table = "fabric_warehouse_write_table",
    read_delta_table = "fabric_onelake_read_delta_table",
    mirrored_schemas = "fabric_mirrored_database_schemas",
    mirrored_table = "fabric_mirrored_database_table",
    mirrored_tables = "fabric_mirrored_database_tables",
    mirrored_read_table = "fabric_mirrored_database_read_table"
  )
  local_r6_method_mocks(unique(unname(mapping)), calls)
  warehouse <- r6_test_record("Warehouse")
  mirrored <- r6_test_record("MirroredDatabase")

  expect_r6_delegation(
    warehouse,
    "schemas",
    list(),
    mapping[["schemas"]],
    calls,
    "warehouse"
  )
  expect_r6_delegation(
    warehouse,
    "table",
    list(table = "orders"),
    mapping[["table"]],
    calls,
    "warehouse"
  )
  expect_r6_delegation(
    warehouse,
    "tables",
    list(),
    mapping[["tables"]],
    calls,
    "warehouse"
  )
  expect_r6_delegation(
    warehouse,
    "read_table",
    list(table = "orders"),
    mapping[["read_table"]],
    calls,
    "warehouse"
  )
  expect_r6_delegation(
    warehouse,
    "write_table",
    list(
      table = "orders",
      data = data.frame(id = 1L),
      staging_lakehouse = "stage"
    ),
    mapping[["write_table"]],
    calls,
    "warehouse"
  )
  delta <- expect_r6_delegation(
    warehouse,
    "read_delta_table",
    list(table_path = "Tables/dbo/orders"),
    mapping[["read_delta_table"]],
    calls,
    "lakehouse_name"
  )
  expect_identical(delta[["workspace_name"]], warehouse[["workspaceId"]])

  mirrored_methods <- c(
    schemas = "mirrored_schemas",
    table = "mirrored_table",
    tables = "mirrored_tables",
    read_table = "mirrored_read_table"
  )
  for (method in names(mirrored_methods)) {
    alias <- mirrored_methods[[method]]
    expect_r6_delegation(
      mirrored,
      method,
      if (method %in% c("table", "read_table")) {
        list(table = "orders")
      } else {
        list()
      },
      mapping[[alias]],
      calls,
      "mirrored_database"
    )
  }
  mirrored_delta <- expect_r6_delegation(
    mirrored,
    "read_delta_table",
    list(table_path = "Tables/dbo/orders"),
    mapping[["read_delta_table"]],
    calls,
    "lakehouse_name"
  )
  expect_identical(mirrored_delta[["workspace_name"]], mirrored[["workspaceId"]])
})

test_that("KQL methods resume status records reconstructed from raw IDs", {
  database <- fabric_r6_record(
    list(
      id = "11111111-1111-4111-8111-111111111111",
      type = "KQLDatabase",
      displayName = "Telemetry",
      ingestion_service_uri = "https://ingest-cluster.kusto.fabric.microsoft.com"
    ),
    legacy_class = c("fabric_item", "list"),
    credential = fabric_credential(token = "discovery-token")
  )
  calls <- 0L
  httr2::local_mocked_responses(function(req) {
    calls <<- calls + 1L
    kusto_ingestion_test_response(
      if (calls < 3L) {
        kusto_ingestion_test_status(in_progress = 1L)
      } else {
        kusto_ingestion_test_status(succeeded = 1L)
      },
      url = req[["url"]]
    )
  })
  status <- database[["ingestion_status"]]("saved-operation", table = "Raw")
  status <- database[["ingestion_status"]](status)
  saved <- unserialize(serialize(status, NULL))
  result <- database[["ingestion_wait"]](saved)
  expect_identical(result[["state"]], "Succeeded")
  expect_identical(result[["operation_id"]], "saved-operation")
})

test_that("KQL and GraphQL methods all delegate their item identity", {
  calls <- new.env(parent = emptyenv())
  mapping <- c(
    query = "fabric_kql_query",
    tables = "fabric_kql_tables",
    read_table = "fabric_kql_read_table",
    ingest = "fabric_kql_ingest",
    write_table = "fabric_kql_write_table",
    export = "fabric_kql_export",
    ingestion_status = "fabric_kql_ingestion_status",
    graphql_query = "fabric_graphql_query",
    schema = "fabric_graphql_schema",
    paginate = "fabric_graphql_paginate"
  )
  local_r6_method_mocks(unique(unname(mapping)), calls)
  credential <- fabric_credential(token = "discovery-token")
  database <- r6_test_record("KQLDatabase", credential)
  api <- r6_test_record("GraphQLApi")
  arguments <- list(
    query = list(query = "StormEvents | take 1"),
    read_table = list(table = "StormEvents"),
    ingest = list(table = "events", sources = "source.csv", format = "csv"),
    write_table = list(table = "events", data = data.frame(id = 1L)),
    export = list(query = "events", destination = "Files/export")
  )

  for (method in c(
    "query",
    "tables",
    "read_table",
    "ingest",
    "write_table",
    "export"
  )) {
    expect_r6_delegation(
      database,
      method,
      arguments[[method]] %||% list(),
      mapping[[method]],
      calls,
      "cluster"
    )
  }

  raw_status <- expect_r6_delegation(
    database,
    "ingestion_status",
    list(ingestion = "operation-id", table = "events"),
    mapping[["ingestion_status"]],
    calls,
    "cluster"
  )
  expect_identical(raw_status[["wait"]], FALSE)
  expect_s3_class(raw_status[["token"]], "fabric_credential")
  ingestion <- structure(
    list(id = "operation-id"),
    class = "fabric_kql_ingestion"
  )
  handle_status <- expect_r6_delegation(
    database,
    "ingestion_wait",
    list(ingestion = ingestion),
    mapping[["ingestion_status"]],
    calls
  )
  expect_null(handle_status[["cluster"]])
  expect_identical(handle_status[["wait"]], TRUE)

  expect_r6_delegation(
    api,
    "query",
    list(query = "{ products { id } }"),
    mapping[["graphql_query"]],
    calls,
    "api"
  )
  expect_r6_delegation(
    api,
    "schema",
    list(),
    mapping[["schema"]],
    calls,
    "api"
  )
  expect_r6_delegation(
    api,
    "paginate",
    list(query = "query", next_cursor = identity),
    mapping[["paginate"]],
    calls,
    "api"
  )
})

test_that("Semantic-model lifecycle methods preserve raw and handle context", {
  calls <- new.env(parent = emptyenv())
  functions <- c(
    "fabric_pbi_dax_query",
    "fabric_pbi_refresh",
    "fabric_pbi_refresh_history",
    "fabric_pbi_refresh_status",
    "fabric_pbi_refresh_wait",
    "fabric_pbi_refresh_cancel"
  )
  local_r6_method_mocks(functions, calls)
  model <- r6_test_record(
    "SemanticModel",
    fabric_credential(token = "discovery-token")
  )

  expect_r6_delegation(
    model,
    "dax_query",
    list(dax = "EVALUATE ROW(\"x\", 1)"),
    "fabric_pbi_dax_query",
    calls,
    "connstr"
  )
  expect_r6_delegation(
    model,
    "refresh",
    list(),
    "fabric_pbi_refresh",
    calls,
    "connstr"
  )
  expect_r6_delegation(
    model,
    "refresh_history",
    list(),
    "fabric_pbi_refresh_history",
    calls,
    "connstr"
  )
  raw_status <- expect_r6_delegation(
    model,
    "refresh_status",
    list(refresh = "33333333-3333-4333-8333-333333333333"),
    "fabric_pbi_refresh_status",
    calls,
    "connstr"
  )
  expect_identical(raw_status[["refresh"]], "33333333-3333-4333-8333-333333333333")

  handle <- structure(list(id = "refresh-id"), class = "fabric_pbi_refresh")
  handle_status <- expect_r6_delegation(
    model,
    "refresh_status",
    list(refresh = handle),
    "fabric_pbi_refresh_status",
    calls
  )
  expect_null(handle_status[["connstr"]])
  expect_s3_class(handle_status[["token"]], "fabric_credential")
  expect_r6_delegation(
    model,
    "refresh_wait",
    list(refresh = handle),
    "fabric_pbi_refresh_wait",
    calls
  )
  raw_cancel <- expect_r6_delegation(
    model,
    "refresh_cancel",
    list(refresh = "33333333-3333-4333-8333-333333333333"),
    "fabric_pbi_refresh_cancel",
    calls,
    "connstr"
  )
  expect_identical(raw_cancel[["refresh"]], "33333333-3333-4333-8333-333333333333")
})

test_that("Runnable item methods cover the complete job lifecycle", {
  calls <- new.env(parent = emptyenv())
  functions <- c(
    "fabric_job_run",
    "fabric_job_status",
    "fabric_job_wait",
    "fabric_job_cancel",
    "fabric_job_instances",
    "fabric_job_schedules",
    "fabric_job_schedule_create",
    "fabric_job_schedule_update",
    "fabric_job_schedule_delete"
  )
  local_r6_method_mocks(functions, calls)
  notebook <- r6_test_record(
    "Notebook",
    fabric_credential(token = "discovery-token")
  )
  job <- structure(list(id = "job-id"), class = "fabric_job")

  item_methods <- c(
    run = "fabric_job_run",
    instances = "fabric_job_instances",
    schedules = "fabric_job_schedules"
  )
  for (method in names(item_methods)) {
    expect_r6_delegation(
      notebook,
      method,
      list(),
      item_methods[[method]],
      calls,
      "item"
    )
  }
  expect_r6_delegation(
    notebook,
    "status",
    list(job = job),
    "fabric_job_status",
    calls,
    "item"
  )
  wait_call <- expect_r6_delegation(
    notebook,
    "wait",
    list(job = job),
    "fabric_job_wait",
    calls
  )
  expect_identical(wait_call[["job"]], job)
  expect_s3_class(wait_call[["token"]], "fabric_credential")
  expect_r6_delegation(
    notebook,
    "cancel",
    list(job = "33333333-3333-4333-8333-333333333333"),
    "fabric_job_cancel",
    calls,
    "item"
  )

  configuration <- list(type = "Daily", interval = 1)
  create <- expect_r6_delegation(
    notebook,
    "schedule_create",
    list(configuration = configuration),
    "fabric_job_schedule_create",
    calls,
    "item"
  )
  expect_identical(create[["configuration"]], configuration)
  update <- expect_r6_delegation(
    notebook,
    "schedule_update",
    list(schedule_id = "schedule-id", configuration = configuration),
    "fabric_job_schedule_update",
    calls,
    "item"
  )
  expect_identical(update[["schedule_id"]], "schedule-id")
  delete <- expect_r6_delegation(
    notebook,
    "schedule_delete",
    list(schedule_id = "schedule-id"),
    "fabric_job_schedule_delete",
    calls,
    "item"
  )
  expect_identical(delete[["schedule_id"]], "schedule-id")
})
test_that("R6 Livy session creation keeps discovery application authentication", {
  credential <- fabric_credential(
    "tenant",
    "client",
    auth_args = list(password = "synthetic")
  )
  audiences <- list()
  credential[["provider"]] <- function(audience, force_refresh = FALSE) {
    audiences[[length(audiences) + 1L]] <<- audience
    "synthetic"
  }
  fabric_get_token(credential, .fabric_audience[["fabric"]])
  item <- fabric_r6_record(
    list(
      id = "11111111-1111-4111-8111-111111111111",
      workspaceId = "22222222-2222-4222-8222-222222222222",
      displayName = "Lake",
      type = "Lakehouse",
      livy_url = "https://api.fabric.microsoft.com/livy"
    ),
    legacy_class = c("fabric_item", "list"),
    credential = credential
  )
  httr2::local_mocked_responses(function(req) {
    httr2::response(
      201L,
      headers = list(`content-type` = "application/json"),
      body = charToRaw('{"id":1,"state":"starting"}'),
      url = req[["url"]]
    )
  })
  session <- item[["livy_session"]](verbose = FALSE)
  expect_s3_class(session, "FabricLivySession")
  expect_identical(
    audiences,
    list(.fabric_audience[["fabric"]], .fabric_audience[["power_bi"]])
  )
})
test_that("item refresh preserves workspace identity and OneLake routing", {
  dfs <- "https://22222222222242228222222222222222.z22.dfs.fabric.microsoft.com"
  for (type in c("Lakehouse", "SemanticModel")) {
    record <- r6_test_record(type)[["as_list"]]()
    record[["workspaceDisplayName"]] <- "Private Workspace"
    record[["workspaceType"]] <- "Personal"
    record[["workspaceTenantId"]] <- "33333333-3333-4333-8333-333333333333"
    record[["workspaceOwner"]] <- "owner@example.com"
    record[["workspaceOneLakeDfsEndpoint"]] <- dfs
    item <- fabric_r6_record(
      record,
      class(record),
      fabric_credential(token = "token")
    )
    httr2::local_mocked_responses(function(req) {
      body <- list(id = record[["id"]], type = type, displayName = "Updated item")
      httr2::response(
        200L,
        headers = list("content-type" = "application/json"),
        body = charToRaw(jsonlite::toJSON(body, auto_unbox = TRUE))
      )
    })
    fresh <- item[["details"]](detail = FALSE)
    expect_identical(fresh[["displayName"]], "Updated item")
    for (name in c(
      "workspaceDisplayName",
      "workspaceType",
      "workspaceTenantId",
      "workspaceOwner"
    )) {
      expect_identical(fresh[["get"]](name), record[[name]])
    }
    expect_identical(onelake_resolve_target(NULL, fresh)[["dfs_base"]], dfs)
    if (type == "SemanticModel") {
      expect_match(
        fresh[["dax_connection_string"]],
        "/home/myworkspace/owner",
        fixed = TRUE
      )
    }
  }
})

test_that("generic item details fetch current Core metadata and deletions", {
  for (type in c("Report", "UserDataFunction")) {
    item <- r6_test_record(type)
    urls <- character()
    deleted <- FALSE
    local_mocked_bindings(
      .httr2_perform = function(req, ...) {
        urls <<- c(urls, req[["url"]])
        is_item <- grepl("/items/", req[["url"]], fixed = TRUE)
        if (is_item && deleted) {
          rlang::abort(
            "ItemNotFound",
            class = "fabric_http_error",
            status_code = 404L
          )
        }
        body <- if (is_item) {
          list(id = item[["id"]], displayName = "New name", type = type)
        } else {
          list(id = item[["workspaceId"]], displayName = "Workspace")
        }
        httr2::response(
          status_code = 200L,
          headers = list("content-type" = "application/json"),
          body = charToRaw(jsonlite::toJSON(body, auto_unbox = TRUE))
        )
      }
    )
    fresh <- item[["details"]](detail = FALSE, token = "test-token")
    expect_identical(fresh[["displayName"]], "New name")
    expect_equal(sum(grepl("/items/", urls, fixed = TRUE)), 1L)
    deleted <- TRUE
    error <- rlang::catch_cnd(item[["details"]](
      detail = FALSE,
      token = "test-token"
    ))
    expect_s3_class(error, "fabric_http_error")
  }
})
