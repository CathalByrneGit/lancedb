\name{lancedb_table_stats}
\alias{lancedb_table_stats}
\alias{lancedb_prewarm_index}
\alias{lancedb_prewarm_data}
\alias{lancedb_wait_for_index}
\title{Inspect and warm a LanceDB table}
\usage{
lancedb_table_stats(table)

lancedb_prewarm_index(table, index_name)

lancedb_prewarm_data(table, columns = NULL)

lancedb_wait_for_index(table, index_names, timeout = 60)
}
\arguments{
\item{table}{A LanceDB table.}
\item{index_name}{A single index name, as returned by \code{lancedb_list_indices()}.}
\item{columns}{Character vector of columns to warm, or NULL for all columns.}
\item{index_names}{Character vector of index names to wait for.}
\item{timeout}{Maximum wait in seconds. The call blocks while waiting.}
}
\description{Read table statistics, warm caches, or wait for indexes to become ready.}
\details{
Statistics include live and deleted row counts, index count, recorded file bytes
and a summary of rows per fragment. A missing deletion count is returned as NA.
Cache warming can read substantial amounts of data. Data prewarming requires
LanceDB Enterprise with this engine version.
}
\value{Table statistics as a named list, or the table invisibly for the maintenance calls.}
