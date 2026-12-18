# Extract comparable parent IDs from Fabric and Power BI resource paths.
# A regional host or an unscoped operations URL carries no new identity.
fabric_route_scope <- function(url) {
  path <- sub("[?#].*$", "", url %||% "")
  path <- sub("^https?://[^/]+", "", path, ignore.case = TRUE)
  parts <- strsplit(tolower(sub("^/+", "", path)), "/", fixed = TRUE)[[1L]]
  scope <- list()
  start <- which(parts %in% c("workspaces", "groups", "datasets"))[1L]
  if (is.na(start)) return(scope)
  if (parts[start] %in% c("workspaces", "groups")) {
    if (fabric_is_guid(parts[start + 1L])) scope$workspace_id <- parts[start + 1L]
    start <- start + 2L
  }
  collections <- c(
    "items", "lakehouses", "warehouses", "mirroreddatabases", "notebooks",
    "sparkjobdefinitions", "datapipelines", "graphqlapis", "semanticmodels",
    "sqldatabases", "kqldatabases", "eventhouses", "datasets"
  )
  if (parts[start] %in% collections && fabric_is_guid(parts[start + 1L])) {
    scope$item_id <- parts[start + 1L]
  }
  if (identical(parts[start + 2L], "jobs") && identical(parts[start + 4L], "schedules")) {
    scope$job_type <- parts[start + 3L]
  }
  scope
}

fabric_scope_conflict <- function(scope, expected) {
  for (field in intersect(names(scope), names(expected))) {
    if (!is.null(scope[[field]]) && !is.null(expected[[field]]) &&
        !identical(tolower(scope[[field]]), tolower(expected[[field]]))) {
      return(TRUE)
    }
  }
  FALSE
}

fabric_check_item_endpoint <- function(url, record, workspace_id = NULL) {
  expected <- list(
    workspace_id = workspace_id %||% fabric_item_workspace_id(record),
    item_id = fabric_record_value(record, "id")
  )
  if (fabric_scope_conflict(fabric_route_scope(url), expected)) {
    .fabric_abort(
      "The endpoint belongs to a different Fabric workspace or item",
      class = "fabric_item_target_conflict"
    )
  }
  url
}
