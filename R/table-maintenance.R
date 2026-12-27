#' Inspect and warm a LanceDB table
#'
#' @param table A LanceDB table.
#' @param index_name A single index name, as returned by [lancedb_list_indices()].
#' @param columns Character vector of columns to warm, or NULL for all columns.
#' @param index_names Character vector of index names to wait for.
#' @param timeout Maximum wait in seconds. The call blocks while waiting.
#' @return Table statistics as a named list, or the table invisibly for the
#'   maintenance calls.
#' @details Statistics include live and deleted row counts, index count,
#'   recorded file bytes and a summary of rows per fragment. A missing deletion
#'   count is returned as NA. Cache warming can read substantial amounts of
#'   data. Data prewarming requires LanceDB Enterprise with this engine version.
#' @export
lancedb_table_stats <- function(table) {
  stopifnot(inherits(table, "lancedb_table"))
  result <- .Call("wrap__rust_table_stats", table$ptr)
  if (is.character(result)) stop(result, call. = FALSE)
  result
}

#' @rdname lancedb_table_stats
#' @export
lancedb_prewarm_index <- function(table, index_name) {
  stopifnot(inherits(table, "lancedb_table"), length(index_name) == 1L)
  validate_maintenance_names(index_name)
  check_maintenance_result(.Call("wrap__rust_prewarm_index", table$ptr, index_name))
  invisible(table)
}

#' @rdname lancedb_table_stats
#' @export
lancedb_prewarm_data <- function(table, columns = NULL) {
  stopifnot(inherits(table, "lancedb_table"))
  if (!is.null(columns)) validate_maintenance_names(columns)
  check_maintenance_result(.Call("wrap__rust_prewarm_data", table$ptr, columns))
  invisible(table)
}

#' @rdname lancedb_table_stats
#' @export
lancedb_wait_for_index <- function(table, index_names, timeout = 60) {
  stopifnot(inherits(table, "lancedb_table"), is.numeric(timeout),
            length(timeout) == 1L, is.finite(timeout), timeout >= 0)
  validate_maintenance_names(index_names)
  check_maintenance_result(
    .Call("wrap__rust_wait_for_index", table$ptr, index_names, as.double(timeout))
  )
  invisible(table)
}

validate_maintenance_names <- function(x) {
  stopifnot(is.character(x), length(x) > 0L, !anyNA(x), all(nzchar(x)))
}

check_maintenance_result <- function(result) {
  if (!is.null(result)) stop(result, call. = FALSE)
}
