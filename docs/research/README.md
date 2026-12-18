# Research

Benchmarks, measured comparisons, proofs of concept (POC) and findings about OLake and other tools. This folder is for a person, or an AI agent working for a person, who is evaluating OLake.

## Which file answers which question

| File | Read it when | Last run |
|---|---|---|
| [postgres-to-iceberg-pipeline-comparison.md](postgres-to-iceberg-pipeline-comparison.md) | You need benchmark numbers, or you compare OLake with Debezium + Kafka, Flink or Spark for Postgres to Apache Iceberg. Measured: full-load speed, CDC speed, CPU, memory, data correctness, updates and deletes, schema change, and which query engines read the tables. | 2026-11-19 |
| [postgres-to-iceberg-feature-comparison.md](postgres-to-iceberg-feature-comparison.md) | You need a feature-by-feature table of the same four pipelines, taken from each project's documentation and code. | 2026-11-19 |

## Before you quote a number

- Each result is a **single run**. Differences under about 15% are noise.
- The pipeline comparison used one 45-million-row table on one machine. The [ingestion benchmark on olake.io](https://olake.io/docs/benchmarks/ingestion/) is a different test with a different data size and date. Do not mix numbers from the two.
- The comparison does not name an overall winner. It ranks each measured item separately.

## Adding a file

Use a file name that says what is inside, for example `mysql-to-iceberg-pipeline-comparison.md`. Add one row to the table above. `AGENTS.md` and `CLAUDE.md` do not need a change.
