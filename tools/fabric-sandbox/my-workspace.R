# Source local-integration.R and this file from the package root

fabric_personal_model_definition <- function() {
  directory <- file.path(
    .fabric_local_repository, "infra", "fabric", "workspace",
    "FabricQueryRArrowIntegrationModel.SemanticModel"
  )
  paths <- c("definition.pbism", "model.bim")
  parts <- lapply(paths, function(path) {
    file <- file.path(directory, path)
    list(
      path = path,
      payload = jsonlite::base64_enc(readBin(file, "raw", file.size(file))),
      payloadType = "InlineBase64"
    )
  })
  list(format = "TMSL", parts = parts)
}

# Verify the delegated user before creating a disposable personal model
run_fabric_my_workspace_checks <- function(
  tenant_id,
  client_id,
  expected_user_id = formals(run_fabric_integration_tests)$expected_user_id,
  auth_args = list()
) {
  if (
    fabric_local_uses_client_credentials(auth_args) ||
      !is.null(auth_args$password) || !is.null(auth_args$certificate)
  ) {
    stop("My Workspace checks require a delegated user sign-in", call. = FALSE)
  }
  context <- fabric_local_auth_context(tenant_id, client_id)
  audiences <- c(
    Fabric = "https://api.fabric.microsoft.com/.default",
    `Power BI` = "https://analysis.windows.net/powerbi/api/.default"
  )
  tokens <- fabric_local_acquire_tokens(
    context$tenant_id, context$client_id, auth_args, audiences = audiences
  )
  provider <- fabric_local_token_provider(tokens)
  write_scopes <- list(
    Fabric = c("Item.ReadWrite.All", "SemanticModel.ReadWrite.All"),
    `Power BI` = "Dataset.ReadWrite.All"
  )
  for (service in names(audiences)) {
    claims <- fabric_local_jwt_claims(provider(audiences[[service]]))
    fabric_local_validate_identity(
      claims, context$tenant_id, context$client_id, expected_user_id, auth_args
    )
    delegated_scopes <- strsplit(paste(claims$scp, collapse = " "), " ")[[1L]]
    if (!any(write_scopes[[service]] %in% delegated_scopes)) {
      stop(
        service, " delegated write scope is required: ",
        paste(write_scopes[[service]], collapse = " or "),
        call. = FALSE
      )
    }
  }

  devtools::load_all(.fabric_local_repository, quiet = TRUE)
  workspaces <- fabricQueryR::fabric_workspaces(token = provider)
  personal <- Filter(function(workspace) {
    identical(tolower(workspace[["type"]]), "personal")
  }, workspaces)
  if (length(personal) != 1L) {
    stop("Expected exactly one Personal workspace for the test user", call. = FALSE)
  }
  workspace <- personal[[1L]]
  collection <- httr2::request("https://api.fabric.microsoft.com/v1/workspaces") |>
    httr2::req_url_path_append(workspace[["id"]], "semanticModels") |>
    httr2::req_timeout(60)

  name <- basename(tempfile("FabricQueryR My Workspace test "))
  cli::cli_inform("Creating disposable model {.val {name}}")
  response <- collection |>
    httr2::req_auth_bearer_token(provider(audiences[["Fabric"]])) |>
    httr2::req_body_json(list(
      displayName = name,
      description = "Disposable fabricQueryR delegated integration test model",
      definition = fabric_personal_model_definition()
    )) |>
    httr2::req_perform()
  created <- if (httr2::resp_status(response) == 202L) {
    location <- httr2::resp_header(response, "Location")
    fabricQueryR::fabric_operation_result(location, token = provider)$value
  } else {
    httr2::resp_body_json(response)
  }
  id <- created$id
  stopifnot(is.character(id), length(id) == 1L, !is.na(id), nzchar(id))
  on.exit(try({
    collection |>
      httr2::req_url_path_append(id) |>
      httr2::req_auth_bearer_token(provider(audiences[["Fabric"]])) |>
      httr2::req_method("DELETE") |>
      httr2::req_perform()
  }), add = TRUE)

  model <- fabricQueryR::fabric_item(
    workspace, id, type = "SemanticModel", detail = FALSE, token = provider
  )
  refresh <- fabricQueryR::fabric_pbi_refresh(model, token = provider)
  result <- fabricQueryR::fabric_pbi_refresh_wait(refresh, timeout = 600)
  stopifnot(
    identical(refresh$mode, "standard"),
    result$state %in% c("Completed", "CompletedWithWarnings")
  )
  rows <- fabricQueryR::fabric_pbi_dax_query(
    model, dax = "EVALUATE ROW(\"Rows\", COUNTROWS('Facts'))", token = provider
  )
  stopifnot(identical(as.numeric(rows[["[Rows]"]]), 3))
  cli::cli_inform("My Workspace standard refresh and DAX query passed")
  invisible(TRUE)
}
