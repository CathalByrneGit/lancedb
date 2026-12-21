# Tests for table management (tags, clone, empty tables, index stats) and the
# adaptive vector-search parameters. Require the compiled Rust backend.

skip_if_not_installed("arrow")

skip_if_no_backend <- function() {
  tryCatch({
    rust_connect(tempdir())
    TRUE
  }, error = function(e) {
    skip("LanceDB Rust backend not available (not compiled)")
  })
}

new_con <- function(suffix) {
  lancedb_connect(file.path(tempdir(), paste0("lancedb_mgmt_", Sys.getpid(), "_", suffix)))
}

vec_df <- function(n, dim = 4) {
  df <- data.frame(id = 1:n, text = paste("doc", 1:n, rep(c("alpha", "beta"), length.out = n)),
                   stringsAsFactors = FALSE)
  df$vec <- I(lapply(1:n, function(i) as.double(rnorm(dim))))
  df
}

test_that("lancedb_table_exists reflects created and dropped tables", {
  skip_if_no_backend()
  con <- new_con("exists")
  expect_false(lancedb_table_exists(con, "t"))
  lancedb_create_table(con, "t", data.frame(a = 1:3))
  expect_true(lancedb_table_exists(con, "t"))
  lancedb_drop_table(con, "t")
  expect_false(lancedb_table_exists(con, "t"))
})

test_that("tags can be created, listed, resolved, updated, deleted", {
  skip_if_no_backend()
  con <- new_con("tags")
  tbl <- lancedb_create_table(con, "t", data.frame(a = 1:3))
  v1 <- lancedb_table_version(tbl)
  lancedb_tag_create(tbl, "first")
  lancedb_add(tbl, data.frame(a = 4:6))
  v2 <- lancedb_table_version(tbl)
  expect_gt(v2, v1)

  tags <- lancedb_tags_list(tbl)
  expect_s3_class(tags, "data.frame")
  expect_equal(tags$tag, "first")
  expect_equal(tags$version, v1)
  expect_equal(lancedb_tag_version(tbl, "first"), v1)

  lancedb_tag_update(tbl, "first", v2)
  expect_equal(lancedb_tag_version(tbl, "first"), v2)

  lancedb_tag_delete(tbl, "first")
  expect_equal(nrow(lancedb_tags_list(tbl)), 0)
})

test_that("lancedb_checkout accepts a tag name", {
  skip_if_no_backend()
  con <- new_con("tagcheckout")
  tbl <- lancedb_create_table(con, "t", data.frame(a = 1:3))
  lancedb_tag_create(tbl, "three_rows")
  lancedb_add(tbl, data.frame(a = 4:6))
  expect_equal(lancedb_count_rows(tbl), 6)
  lancedb_checkout(tbl, "three_rows")
  expect_equal(lancedb_count_rows(tbl), 3)
  lancedb_checkout_latest(tbl)
  expect_equal(lancedb_count_rows(tbl), 6)
})

test_that("lancedb_clone_table makes a shallow clone at a version", {
  skip_if_no_backend()
  con <- new_con("clone")
  tbl <- lancedb_create_table(con, "src", data.frame(a = 1:3))
  v <- lancedb_table_version(tbl)
  lancedb_add(tbl, data.frame(a = 4:6))

  clone <- lancedb_clone_table(con, "snap", tbl, version = v)
  expect_s3_class(clone, "lancedb_table")
  expect_equal(lancedb_count_rows(clone), 3)
  expect_equal(lancedb_count_rows(tbl), 6)
  expect_true(lancedb_table_exists(con, "snap"))
})

test_that("lancedb_clone_table rejects version and tag together", {
  skip_if_no_backend()
  con <- new_con("clone_bad")
  tbl <- lancedb_create_table(con, "src", data.frame(a = 1:3))
  expect_error(
    lancedb_clone_table(con, "x", tbl, version = 1, tag = "t"),
    "at most one"
  )
})

test_that("lancedb_create_empty_table builds a table from a schema or data.frame", {
  skip_if_no_backend()
  con <- new_con("empty")
  proto <- data.frame(id = integer(0), name = character(0))
  tbl <- lancedb_create_empty_table(con, "e", proto)
  expect_equal(lancedb_count_rows(tbl), 0)
  expect_equal(lancedb_schema(tbl)$name, c("id", "name"))
  lancedb_add(tbl, data.frame(id = 1:2, name = c("a", "b")))
  expect_equal(lancedb_count_rows(tbl), 2)

  sch <- arrow::schema(x = arrow::int32(), y = arrow::utf8())
  tbl2 <- lancedb_create_empty_table(con, "e2", sch)
  expect_equal(lancedb_schema(tbl2)$name, c("x", "y"))

  expect_error(lancedb_create_empty_table(con, "e3", 42), "schema")
})

test_that("create_index accepts a name and index_stats reports coverage", {
  skip_if_no_backend()
  con <- new_con("istats")
  tbl <- lancedb_create_table(con, "t", vec_df(50))
  lancedb_create_index(tbl, "id", index_type = "btree", name = "my_id_idx")
  expect_true("my_id_idx" %in% lancedb_list_indices(tbl)$name)

  st <- lancedb_index_stats(tbl, "my_id_idx")
  expect_equal(st$num_indexed_rows, 50)
  expect_equal(st$num_unindexed_rows, 0)

  lancedb_add(tbl, vec_df(5))
  st2 <- lancedb_index_stats(tbl, "my_id_idx")
  expect_equal(st2$num_unindexed_rows, 5)

  expect_null(lancedb_index_stats(tbl, "no_such_index"))
})

test_that("IVF_RQ and IVF_HNSW_FLAT indexes can be built", {
  skip_if_no_backend()
  con <- new_con("newidx")
  tbl <- lancedb_create_table(con, "t", vec_df(300, dim = 16))
  expect_no_error(
    lancedb_create_index(tbl, "vec", index_type = "ivf_rq", num_partitions = 2,
                         num_bits = 1, name = "rq_idx")
  )
  expect_no_error(
    lancedb_create_index(tbl, "vec", index_type = "ivf_hnsw_flat", num_partitions = 2,
                         name = "hnsw_flat_idx")
  )
  idx <- lancedb_list_indices(tbl)
  expect_true(all(c("rq_idx", "hnsw_flat_idx") %in% idx$name))
})

test_that("adaptive search parameters are stored and validated", {
  skip_if_no_backend()
  con <- new_con("adaptive_cfg")
  tbl <- lancedb_create_table(con, "t", vec_df(20))
  q <- lancedb_search(tbl, c(1, 2, 3, 4), minimum_nprobes = 2, maximum_nprobes = 8,
                      search_effort = 0.7, approx_mode = "fast")
  expect_equal(q$search_config$minimum_nprobes, 2L)
  expect_equal(q$search_config$maximum_nprobes, 8L)
  expect_equal(q$search_config$search_effort, 0.7)
  expect_equal(q$search_config$approx_mode, "fast")

  expect_error(lancedb_search(tbl, c(1, 2, 3, 4), search_effort = 2))
  expect_error(lancedb_search(tbl, c(1, 2, 3, 4), approx_mode = "bogus"))
  expect_error(lancedb_search(tbl, c(1, 2, 3, 4), minimum_nprobes = 0))
})

test_that("adaptive search parameters execute against an index", {
  skip_if_no_backend()
  con <- new_con("adaptive_exec")
  tbl <- lancedb_create_table(con, "t", vec_df(300, dim = 8))
  lancedb_create_index(tbl, "vec", index_type = "ivf_pq", num_partitions = 4,
                       num_sub_vectors = 2)
  res <- lancedb_search(tbl, rnorm(8), minimum_nprobes = 2, maximum_nprobes = 4,
                        search_effort = 0.5, approx_mode = "accurate") |>
    slice_head.lancedb_lazy(n = 5) |>
    collect.lancedb_lazy()
  expect_equal(nrow(res), 5)
})

test_that("hybrid search accepts rrf_k and executes", {
  skip_if_no_backend()
  con <- new_con("rrf")
  tbl <- lancedb_create_table(con, "t", vec_df(60))
  lancedb_create_index(tbl, "text", index_type = "fts")
  q <- lancedb_hybrid_search(tbl, c(1, 2, 3, 4), "alpha", column = "vec", rrf_k = 30)
  expect_equal(q$search_config$rrf_k, 30)
  res <- q |> slice_head.lancedb_lazy(n = 5) |> collect.lancedb_lazy()
  expect_gt(nrow(res), 0)
  expect_error(lancedb_hybrid_search(tbl, c(1, 2, 3, 4), "alpha", rrf_k = -1))
})

test_that("renaming is refused on a local database and leaves the table intact", {
  skip_if_no_backend()
  con <- new_con("rename")
  lancedb_create_table(con, "a", data.frame(x = 1:2))
  expect_error(lancedb_rename_table(con, "a", "b"))
  expect_true(lancedb_table_exists(con, "a"))
  expect_false(lancedb_table_exists(con, "b"))
})

test_that("lancedb_optimize folds new rows into indexes and reports stats", {
  skip_if_no_backend()
  con <- new_con("optimize")
  tbl <- lancedb_create_table(con, "t", vec_df(50))
  lancedb_create_index(tbl, "id", index_type = "btree", name = "id_idx")
  for (i in 1:3) lancedb_add(tbl, vec_df(5))
  expect_equal(lancedb_index_stats(tbl, "id_idx")$num_unindexed_rows, 15)

  res <- lancedb_optimize(tbl, "index")
  expect_type(res, "list")
  expect_equal(lancedb_index_stats(tbl, "id_idx")$num_unindexed_rows, 0)

  res_all <- lancedb_optimize(tbl)
  expect_true(all(c("compaction", "prune") %in% names(res_all)))
  expect_equal(lancedb_count_rows(tbl), 65)

  expect_error(lancedb_optimize(tbl, "bogus"))
})

test_that("connect accepts storage_options and read_consistency_interval", {
  skip_if_no_backend()
  path <- file.path(tempdir(), paste0("lancedb_opts_", Sys.getpid()))
  con <- lancedb_connect(path, storage_options = list(allow_http = TRUE, foo = "bar"),
                         read_consistency_interval = 0)
  tbl <- lancedb_create_table(con, "t", data.frame(a = 1:3))
  expect_equal(lancedb_count_rows(tbl), 3)

  tbl2 <- lancedb_open_table(con, "t", storage_options = list(timeout = "30s"))
  expect_equal(lancedb_count_rows(tbl2), 3)

  # strong consistency: a write via a second handle is visible immediately
  con2 <- lancedb_connect(path)
  lancedb_add(lancedb_open_table(con2, "t"), data.frame(a = 4:5))
  expect_equal(lancedb_count_rows(tbl), 5)

  expect_error(lancedb_connect(path, storage_options = list(1, 2)), "named list")
  expect_error(lancedb_connect(path, read_consistency_interval = -1))
})

test_that("cloud URIs are not path-normalised", {
  expect_equal(storage_options_json(list(a = TRUE, b = 3)), '{"a":"true","b":"3"}')
  expect_equal(storage_options_json(NULL), "{}")
})
