# Vendored files for the Silver job's Deequ checks

Committed so the Glue job, the Docker test image and CI use exactly these bytes, with no download
at deploy or job start. All three are Apache-2.0. `SHA256SUMS` is checked in the Docker build, CI
and tests/test_silver_dq.py.

| File | Source |
|---|---|
| jars/deequ-2.0.21-spark-3.5.jar | Maven Central, com.amazon.deequ:deequ:2.0.21-spark-3.5 |
| jars/dqdl-1.0.0.jar | Maven Central, software.amazon.glue:dqdl:1.0.0 (declared by the Deequ POM) |
| python/pydeequ-1.7.0-py3-none-any.whl | PyPI, pydeequ==1.7.0 |

## Licences

The Deequ jar, the DQDL jar and the PyDeequ wheel are all Apache License 2.0, which allows
redistribution. The full text is in `LICENSE-Apache-2.0.txt`. The wheel also carries its own copy
inside (`pydeequ-1.7.0.dist-info/LICENSE`); the two jars carry none, so this file is theirs.

| File | Licence | Upstream | NOTICE |
|---|---|---|---|
| jars/deequ-2.0.21-spark-3.5.jar | Apache-2.0 | https://github.com/awslabs/deequ | `NOTICE-deequ.txt` (copied from upstream) |
| jars/dqdl-1.0.0.jar | Apache-2.0 | https://github.com/awslabs/dqdl | `NOTICE-dqdl.txt` (copied from upstream) |
| python/pydeequ-1.7.0-py3-none-any.whl | Apache-2.0 | https://github.com/awslabs/python-deequ | none upstream |
