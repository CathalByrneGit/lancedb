run_lancedb_query <- function(x, action) {
  stopifnot(inherits(x, "lancedb_lazy"))
  result <- rust_execute_query(x$table$ptr, x$mode, x$qvec,
                               ops_to_json(x$ops), jsonlite_to_json(x$search_config),
                               action)
  if (is.character(result)) stop(result, call. = FALSE)
  result
}

#' Inspect or execute a LanceDB query plan
#'
#' @param x A lazy LanceDB query.
#' @param verbose Include extra physical plan details.
#' @return A character string. Analysis executes the query and includes runtime metrics.
#' @export
lancedb_explain <- function(x, verbose = FALSE) {
  run_lancedb_query(x, if (isTRUE(verbose)) "verbose" else "explain")$plan
}

#' @rdname lancedb_explain
#' @export
lancedb_analyze <- function(x) {
  run_lancedb_query(x, "analyze")$plan
}

#' Consume a query one batch at a time
#'
#' @param x A lazy LanceDB query.
#' @param callback Function receiving one batch. Return FALSE to stop early.
#' @param as Deliver data frames or Arrow tables.
#' @return The number of rows delivered, invisibly. Batch sizes depend on the engine.
#' @export
lancedb_stream <- function(x, callback, as = c("data.frame", "arrow")) {
  as <- match.arg(as)
  stopifnot(is.function(callback))
  cursor <- run_lancedb_query(x, "stream")
  on.exit(rust_query_next(cursor, TRUE), add = TRUE)
  count <- 0
  repeat {
    bytes <- rust_query_next(cursor, FALSE)
    if (is.null(bytes)) break
    if (is.character(bytes)) stop(bytes, call. = FALSE)
    batch <- arrow::RecordBatchStreamReader$create(bytes)$read_table()
    if (batch$num_rows == 0) next
    count <- count + batch$num_rows
    if (as == "data.frame") batch <- as.data.frame(batch)
    if (identical(callback(batch), FALSE)) break
  }
  invisible(count)
}

#' Rank a collected candidate set using an R scoring function
#'
#' @param x A lazy LanceDB query. Limit the candidates before reranking.
#' @param score Function taking the candidate data frame and returning one
#'   finite numeric score per row. Larger scores rank first.
#' @return A data frame with a .rerank_score column. Ties retain input order.
#' @export
lancedb_rerank <- function(x, score) {
  stopifnot(is.function(score))
  rows <- collect.lancedb_lazy(x)
  if (".rerank_score" %in% names(rows)) stop("Column .rerank_score already exists")
  values <- if (nrow(rows)) score(rows) else numeric()
  if (!is.numeric(values) || !is.null(dim(values)) ||
      length(values) != nrow(rows) || any(!is.finite(values))) {
    stop("Return one finite numeric score per candidate")
  }
  rows$.rerank_score <- values
  group <- if (!is.null(x$search_config$query_width) && "query_index" %in% names(rows)) {
    rows$query_index
  } else {
    rep.int(0L, nrow(rows))
  }
  rows[order(group, -as.double(values), method = "radix"), , drop = FALSE]
}
