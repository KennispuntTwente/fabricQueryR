# Extract comparable parent IDs from Fabric and Power BI resource paths.
# A regional host or an unscoped operations URL carries no new identity.
fabric_route_scope <- function(url) {
  path <- sub("[?#].*$", "", url %||% "")
  path <- sub("^https?://[^/]+", "", path, ignore.case = TRUE)
  parts <- strsplit(tolower(sub("^/+", "", path)), "/", fixed = TRUE)[[1L]]
  scope <- list()
  jobs <- match("jobs", parts)
  if (!is.na(jobs) && identical(parts[jobs + 2L], "schedules")) {
    scope[["job_type"]] <- parts[jobs + 1L]
  }
  collections <- c(
    "items", "lakehouses", "warehouses", "mirroreddatabases", "notebooks",
    "sparkjobdefinitions", "datapipelines", "graphqlapis", "semanticmodels",
    "sqldatabases", "kqldatabases", "eventhouses", "datasets"
  )
  start <- which(parts %in% c("workspaces", "groups", collections))[1L]
  if (is.na(start)) return(scope)
  if (parts[start] %in% c("workspaces", "groups")) {
    if (fabric_is_guid(parts[start + 1L])) scope[["workspace_id"]] <- parts[start + 1L]
    start <- start + 2L
  }
  if (parts[start] %in% collections && fabric_is_guid(parts[start + 1L])) {
    scope[["item_id"]] <- parts[start + 1L]
  }
  scope
}

# A parent item can also end in a GUID. Only the requested collection
# identifies the resource created by a submission.
fabric_location_id <- function(url, collection) {
  if (!is.character(url) || length(url) != 1L || is.na(url)) return(NULL)
  path <- sub("[?#].*$", "", url)
  path <- sub("^https?://[^/]+", "", path, ignore.case = TRUE)
  parts <- strsplit(sub("/+$", "", path), "/", fixed = TRUE)[[1L]]
  n <- length(parts)
  if (n < 2L || tolower(parts[n - 1L]) != collection || !fabric_is_guid(parts[n])) return(NULL)
  parts[n]
}

# A lookup such as ids["prod"] carries an R name that the service never sees.
fabric_same_id <- function(x, y) {
  identical(unname(tolower(x)), unname(tolower(y)))
}

fabric_scope_conflict <- function(scope, expected) {
  for (field in intersect(names(scope), names(expected))) {
    if (!is.null(scope[[field]]) && !is.null(expected[[field]]) &&
        !fabric_same_id(scope[[field]], expected[[field]])) {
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
