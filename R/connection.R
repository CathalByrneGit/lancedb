#' Connect to a LanceDB Database
#'
#' Opens a connection to a LanceDB database. The URI can be a local directory
#' (embedded mode) or object storage (`s3://`, `gs://`, `az://`). Credentials
#' for object storage are read from the usual environment variables, or passed
#' explicitly via `storage_options`.
#'
#' @param uri Character string. Database directory (e.g. `"/tmp/my_lancedb"`)
#'   or object-storage URI (e.g. `"s3://bucket/path"`).
#' @param storage_options Optional named list of storage options, e.g.
#'   `list(region = "us-east-1", endpoint = "http://localhost:9000",
#'   allow_http = "true")` for S3-compatible stores. Values are coerced to
#'   strings. Applies to every table opened from this connection.
#' @param read_consistency_interval Optional number of seconds. `0` checks for
#'   new table versions on every read (strong consistency); a positive value
#'   caches for that long; `NULL` (default) never refreshes automatically.
#'
#' @return A `lancedb_connection` object.
#'
#' @examples
#' \dontrun{
#' con <- lancedb_connect("/tmp/my_lancedb")
#' con <- lancedb_connect("s3://bucket/db", storage_options = list(region = "eu-west-1"))
#' }
#'
#' @export
lancedb_connect <- function(uri, storage_options = NULL,
                            read_consistency_interval = NULL) {
  stopifnot(is.character(uri), length(uri) == 1)
  if (!grepl("^[A-Za-z][A-Za-z0-9+.-]+://", uri)) {
    uri <- normalizePath(uri, mustWork = FALSE)
  }
  if (grepl("^(s3|s3a|gs|az|azure|abfs|abfss)(\\+[a-z]+)?://", uri) && !rust_has_cloud()) {
    stop("This build of lancedb is without cloud storage, so it cannot open ",
         uri, ". Reinstall without `--no-default-features`.", call. = FALSE)
  }
  if (!is.null(read_consistency_interval)) {
    stopifnot(is.numeric(read_consistency_interval),
              length(read_consistency_interval) == 1,
              read_consistency_interval >= 0)
  }

  if (is.null(storage_options) && is.null(read_consistency_interval)) {
    ptr <- rust_connect(uri)
  } else {
    ptr <- rust_connect_opts(uri, storage_options_json(storage_options),
                             read_consistency_interval)
  }

  structure(
    list(ptr = ptr, uri = uri),
    class = "lancedb_connection"
  )
}

storage_options_json <- function(opts) {
  if (is.null(opts) || length(opts) == 0) return("{}")
  if (!is.list(opts) || is.null(names(opts)) || any(names(opts) == "")) {
    stop("`storage_options` must be a named list.", call. = FALSE)
  }
  opts <- lapply(opts, function(v) {
    if (is.logical(v)) tolower(as.character(v)) else as.character(v)
  })
  as.character(jsonlite::toJSON(opts, auto_unbox = TRUE))
}

#' List Tables in a Database
#'
#' Returns the names of all tables in the connected database.
#'
#' @param con A `lancedb_connection` object.
#'
#' @return A character vector of table names.
#'
#' @examples
#' \dontrun{
#' con <- lancedb_connect("/tmp/my_lancedb")
#' lancedb_list_tables(con)
#' }
#'
#' @export
lancedb_list_tables <- function(con) {
  stopifnot(inherits(con, "lancedb_connection"))
  rust_table_names(con$ptr)
}

#' Drop a Table from the Database
#'
#' Permanently removes a table and its data from the database.
#'
#' @param con A `lancedb_connection` object.
#' @param name Character string. Name of the table to drop.
#'
#' @return The connection (invisibly).
#'
#' @examples
#' \dontrun{
#' con <- lancedb_connect("/tmp/my_lancedb")
#' lancedb_drop_table(con, "old_table")
#' }
#'
#' @export
lancedb_drop_table <- function(con, name) {
  stopifnot(inherits(con, "lancedb_connection"))
  stopifnot(is.character(name), length(name) == 1)
  rust_drop_table(con$ptr, name)
  invisible(con)
}

#' Print a LanceDB Connection
#' @param x A `lancedb_connection` object.
#' @param ... Ignored.
#' @export
print.lancedb_connection <- function(x, ...) {
  cat("<lancedb_connection>\n")
  cat("  URI:", x$uri, "\n")
  tables <- tryCatch(
    rust_table_names(x$ptr),
    error = function(e) character(0)
  )
  cat("  Tables:", if (length(tables) == 0) "(none)" else paste(tables, collapse = ", "), "\n")
  invisible(x)
}
