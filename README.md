# lancedb

An R interface to [LanceDB](https://lancedb.com), an embedded vector database
built on Apache Arrow. Rust bindings (via extendr) with a lazy, dplyr-style
query API: build a query with verbs, run it with `collect()`.

**Documentation: <https://cathalbyrnegit.github.io/lancedb/>**

> Community package, not an official LanceDB SDK.

**Try it in your browser:** the [Playground](https://cathalbyrnegit.github.io/lancedb/demo.html)
shows real output, and runs R and lancedb live where the browser allows it.

## Installation

```r
# install.packages("remotes")
remotes::install_github("CathalByrneGit/lancedb")
```

Tagged releases install a prebuilt native library in seconds. Other commits
compile the Rust code (Rust and `protoc` required, 10-30 minutes). See the
[installation guide](https://cathalbyrnegit.github.io/lancedb/articles/installation.html).

## Quick start

```r
library(lancedb)
library(dplyr)

con <- lancedb_connect("/tmp/my_lancedb")

df <- data.frame(id = 1:100, name = paste0("item_", 1:100), score = runif(100))
df$vec <- I(lapply(1:100, function(i) rnorm(4)))   # vector column
tbl <- lancedb_create_table(con, "items", df, mode = "overwrite")

# Lazy query: nothing runs until collect()
lancedb_scan(tbl) %>%
  filter(score > 0.5) %>%
  select(id, name, score) %>%
  slice_head(n = 5) %>%
  collect()

# Vector search
lancedb_search(tbl, c(0.1, 0.2, 0.3, 0.4)) %>%
  slice_head(n = 5) %>%
  collect()
```

## Learn more

| Article | Covers |
|---|---|
| [Getting started](https://cathalbyrnegit.github.io/lancedb/articles/getting-started.html) | Connect, create tables, first queries |
| [Querying](https://cathalbyrnegit.github.io/lancedb/articles/querying.html) | Filters, modifiers, computed columns, result formats |
| [Search](https://cathalbyrnegit.github.io/lancedb/articles/search.html) | Vector, full-text and hybrid search |
| [Indexing](https://cathalbyrnegit.github.io/lancedb/articles/indexing.html) | Scalar, vector and FTS indexes |
| [Managing data](https://cathalbyrnegit.github.io/lancedb/articles/managing-data.html) | Update, upsert, schema evolution, compaction |
| [Time travel](https://cathalbyrnegit.github.io/lancedb/articles/time-travel.html) | Versions, checkout, restore |
| [Function reference](https://cathalbyrnegit.github.io/lancedb/manual.html) | Every exported function |

## License

Apache License 2.0
