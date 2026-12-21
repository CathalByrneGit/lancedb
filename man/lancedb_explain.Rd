\name{lancedb_explain}
\alias{lancedb_explain}
\alias{lancedb_analyze}
\title{Inspect or execute a LanceDB query plan}
\usage{
lancedb_explain(x, verbose = FALSE)

lancedb_analyze(x)
}
\arguments{
\item{x}{A lazy LanceDB query.}
\item{verbose}{Include extra physical plan details.}
}
\description{Explain the native execution plan or run the query with \code{lancedb_analyze()} to measure execution.}
\value{A character string containing the plan and, for analysis, runtime metrics.}
