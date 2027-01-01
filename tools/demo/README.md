# The Playground

Builds the files behind [demo.html](https://cathalbyrnegit.github.io/lancedb/demo.html).
The page itself is `site/demo.Rmd` and `site/demo/`.

```sh
MICROMAMBA=/path/to/micromamba tools/demo/build-disk.sh demo-out
cp -r demo-out/. site/demo/
```

This needs an **arm64 Linux** host, cargo, protoc, node 24 and write access to
`/opt/lancedb-demo`. The files it writes are not committed. The site workflow
calls `.github/workflows/demo-disk.yml`, which runs it on an ARM runner.

| File | Role |
|---|---|
| `build-disk.sh` | the whole build |
| `conda-linux-aarch64.lock` | the exact R and library builds on the disk |
| `unkernel-version.txt` | the unkernel version, from npm |
| `slim.py`, `pack.py` | keep only the files R needs; cut the disk into pieces |
| `repl.R` | the R session the page talks to |
| `check.mjs` | runs the R blocks of `site/demo.Rmd` and records their output |
| `page.test.cjs` | browser tests for the built page: `node page.test.cjs site` |

lancedb is built here without cloud storage and optimised for size. A first
visit downloads about 100 MB.

Write examples in `site/demo.Rmd` as plain `r` blocks. They share one session,
in order. Call `set.seed()` and avoid printing paths or times: two runs must
give the same output.

To update R or a package, solve again and replace the lock file:

```sh
CONDA_OVERRIDE_GLIBC=2.39 CONDA_OVERRIDE_LINUX=6.12 micromamba create -y -p /tmp/solve \
  --platform linux-aarch64 -c conda-forge 'r-base=4.5' r-arrow r-dplyr r-rlang r-jsonlite 'libblas=*=*netlib'
micromamba env export --explicit -p /tmp/solve | grep -v '^#' > tools/demo/conda-linux-aarch64.lock
```
