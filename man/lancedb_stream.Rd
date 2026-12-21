\name{lancedb_stream}
\alias{lancedb_stream}
\title{Consume a query one batch at a time}
\usage{
lancedb_stream(x, callback, as = c("data.frame", "arrow"))
}
\arguments{
\item{x}{A lazy LanceDB query.}
\item{callback}{Function receiving one batch. Return \code{FALSE} to stop early.}
\item{as}{Deliver data frames or Arrow tables.}
}
\description{Read batches as they arrive. Empty batches are skipped. The stream is released on return or error.}
\value{The number of rows delivered, invisibly. Batch sizes depend on the engine.}
