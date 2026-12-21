\name{lancedb_rerank}
\alias{lancedb_rerank}
\title{Rank a collected candidate set using an R scoring function}
\usage{
lancedb_rerank(x, score)
}
\arguments{
\item{x}{A lazy LanceDB query. Limit the candidates before reranking.}
\item{score}{Function taking the candidate data frame and returning one finite numeric score per row. Larger scores rank first.}
}
\description{Collect the candidates and sort by decreasing score within each query. The scoring function sees all candidates together.}
\value{A data frame with a \code{.rerank_score} column. Ties retain input order.}
