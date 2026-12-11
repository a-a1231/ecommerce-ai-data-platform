# Vendored files for the Silver job's Deequ checks

Committed so the Glue job, the Docker test image and CI use exactly these bytes, with no download
at deploy or job start. All three are Apache-2.0. `SHA256SUMS` is checked in the Docker build, CI
and tests/test_silver_dq.py.

| File | Source |
|---|---|
| jars/deequ-2.0.21-spark-3.5.jar | Maven Central, com.amazon.deequ:deequ:2.0.21-spark-3.5 |
| jars/dqdl-1.0.0.jar | Maven Central, software.amazon.glue:dqdl:1.0.0 (declared by the Deequ POM) |
| python/pydeequ-1.7.0-py3-none-any.whl | PyPI, pydeequ==1.7.0 |
