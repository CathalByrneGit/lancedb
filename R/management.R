# Table management: existence, rename, clone, empty tables, tags, index stats.

#' Does a Table Exist?
#'
#' @param con A `lancedb_connection` object.
#' @param name Character string. Table name.
#'
#' @return `TRUE` or `FALSE`.
#' @export
lancedb_table_exists <- function(con, name) {
  stopifnot(inherits(con, "lancedb_connection"))
  stopifnot(is.character(name), length(name) == 1)
  name %in% lancedb_list_tables(con)
}

#' Rename a Table
#'
#' Support depends on the database's catalog: local (directory) databases may
#' not allow renaming, in which case an error is raised.
#'
#' @param con A `lancedb_connection` object.
#' @param old_name,new_name Character strings.
#'
#' @return The connection (invisibly).
#' @export
lancedb_rename_table <- function(con, old_name, new_name) {
  stopifnot(inherits(con, "lancedb_connection"))
  stopifnot(is.character(old_name), length(old_name) == 1)
  stopifnot(is.character(new_name), length(new_name) == 1)
  rust_rename_table(con$ptr, old_name, new_name)
  invisible(con)
}

#' Create an Empty Table from a Schema
#'
#' @param con A `lancedb_connection` object.
#' @param name Character string. Table name.
#' @param schema An [arrow::schema()], or a data.frame / arrow Table whose
#'   columns give the schema (rows are ignored).
#' @param mode `"create"` (error if exists) or `"overwrite"`.
#'
#' @return A `lancedb_table` object.
#' @export
lancedb_create_empty_table <- function(con, name, schema,
                                       mode = c("create", "overwrite")) {
  stopifnot(inherits(con, "lancedb_connection"))
  mode <- match.arg(mode)
  if (inherits(schema, "Schema")) {
    empty <- arrow::arrow_table(schema = schema)
  } else if (is.data.frame(schema) || inherits(schema, "ArrowTabular")) {
    empty <- if (is.data.frame(schema)) {
      arrow::as_arrow_table(vectors_to_fixed_size_list(schema[0, , drop = FALSE]))
    } else {
      schema$Slice(0, 0)
    }
  } else {
    rlang::abort("`schema` must be an arrow schema, data.frame or arrow Table")
  }
  lancedb_create_table(con, name, empty, mode = mode)
}

#' Clone a Table
#'
#' Creates a new table that points at the data of a source table at a given
#' version or tag. Only shallow clones (no data copy) are supported by LanceDB.
#'
#' @param con A `lancedb_connection` object.
#' @param target_name Character string. Name of the new table.
#' @param source A `lancedb_table`, or the URI (character) of the source table.
#' @param version Integer. Source version to clone. Default `NULL` (latest).
#' @param tag Character. Source tag to clone. Cannot be combined with `version`.
#' @param shallow Logical. Must be `TRUE` (the default).
#'
#' @return A `lancedb_table` object for the clone.
#' @export
lancedb_clone_table <- function(con, target_name, source, version = NULL,
                                tag = NULL, shallow = TRUE) {
  stopifnot(inherits(con, "lancedb_connection"))
  stopifnot(is.character(target_name), length(target_name) == 1)
  if (!is.null(version) && !is.null(tag)) {
    rlang::abort("Specify at most one of `version` and `tag`.")
  }
  uri <- if (inherits(source, "lancedb_table")) {
    rust_table_uri(source$ptr)
  } else {
    stopifnot(is.character(source), length(source) == 1)
    source
  }
  ptr <- rust_clone_table(
    con$ptr, target_name, uri,
    if (is.null(version)) NULL else as.numeric(version),
    if (is.null(tag)) NULL else as.character(tag),
    isTRUE(shallow)
  )
  structure(list(ptr = ptr, name = target_name, connection = con),
            class = "lancedb_table")
}

#' Table Tags
#'
#' Tags give names to table versions so you can return to them later with
#' [lancedb_checkout()] or clone from them with [lancedb_clone_table()].
#'
#' @param table A `lancedb_table` object.
#' @param tag Character string. Tag name.
#' @param version Integer. Table version the tag should point at. Defaults to
#'   the table's current version when creating.
#'
#' @return `lancedb_tags_list()` returns a data.frame with columns `tag` and
#'   `version`. `lancedb_tag_version()` returns an integer. The others return
#'   the table invisibly.
#' @name lancedb_tags
NULL

#' @rdname lancedb_tags
#' @export
lancedb_tags_list <- function(table) {
  stopifnot(inherits(table, "lancedb_table"))
  tags <- jsonlite_parse(rust_tags_list(table$ptr))
  data.frame(
    tag = vapply(tags, function(x) x$tag, character(1)),
    version = vapply(tags, function(x) as.integer(x$version), integer(1)),
    stringsAsFactors = FALSE
  )
}

#' @rdname lancedb_tags
#' @export
lancedb_tag_create <- function(table, tag, version = NULL) {
  stopifnot(inherits(table, "lancedb_table"))
  stopifnot(is.character(tag), length(tag) == 1)
  if (is.null(version)) version <- lancedb_table_version(table)
  rust_tag_set(table$ptr, tag, as.integer(version), "create")
  invisible(table)
}

#' @rdname lancedb_tags
#' @export
lancedb_tag_update <- function(table, tag, version) {
  stopifnot(inherits(table, "lancedb_table"))
  stopifnot(is.character(tag), length(tag) == 1, is.numeric(version))
  rust_tag_set(table$ptr, tag, as.integer(version), "update")
  invisible(table)
}

#' @rdname lancedb_tags
#' @export
lancedb_tag_delete <- function(table, tag) {
  stopifnot(inherits(table, "lancedb_table"))
  stopifnot(is.character(tag), length(tag) == 1)
  rust_tag_delete(table$ptr, tag)
  invisible(table)
}

#' @rdname lancedb_tags
#' @export
lancedb_tag_version <- function(table, tag) {
  stopifnot(inherits(table, "lancedb_table"))
  stopifnot(is.character(tag), length(tag) == 1)
  as.integer(rust_tag_version(table$ptr, tag))
}

#' Index Statistics
#'
#' Reports how many rows an index covers and how many are not yet indexed.
#'
#' @param table A `lancedb_table` object.
#' @param name Character string. Index name (see [lancedb_list_indices()]).
#'
#' @return A list with `num_indexed_rows`, `num_unindexed_rows`, `index_type`,
#'   `distance_type` and `num_indices`; or `NULL` if there is no such index.
#' @export
lancedb_index_stats <- function(table, name) {
  stopifnot(inherits(table, "lancedb_table"))
  stopifnot(is.character(name), length(name) == 1)
  out <- jsonlite_parse(rust_index_stats(table$ptr, name))
  out
}
