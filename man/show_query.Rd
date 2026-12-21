\name{show_query}
\alias{show_query}
\alias{show_query.lancedb_lazy}
\title{Show the Query Plan}
\usage{
\method{show_query}{lancedb_lazy}(x, ...)
}
\arguments{
\item{x}{A \code{lancedb_lazy} object.}

\item{...}{Ignored.}
}
\value{
The query object (invisibly).
}
\description{
Displays a human-readable representation of the lazy query plan, similar
to \code{dbplyr}'s \code{show_query()}. Shows the query mode, table name, and all
accumulated operations.
}
\examples{
\dontrun{
lancedb_scan(tbl) \%>\%
  filter(age > 30) \%>\%
  select(name, age) \%>\%
  show_query()
}
}
