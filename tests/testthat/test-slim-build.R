# Runs against a build made with LANCEDB_CARGO_FLAGS=--no-default-features.

test_that("a slim build explains that cloud storage is not available", {
  skip_if_not(Sys.getenv("LANCEDB_TEST_SLIM") == "true", "not a slim build")

  for (uri in c("s3://bucket/db", "gs://bucket/db", "az://container/db")) {
    expect_error(lancedb_connect(uri), "without cloud storage")
  }

  # the session survives and local databases still work
  con <- lancedb_connect(tempfile())
  expect_length(lancedb_list_tables(con), 0)
})
