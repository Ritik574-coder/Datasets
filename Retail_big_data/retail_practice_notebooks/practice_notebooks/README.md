# Retail SQL and DataFrame practice notebooks

Four question-only Jupyter notebooks built from a full scan of this retail dataset.

The complete [portable bundle](../retail_practice_notebooks.zip) includes all four
notebooks, their support code, and reports. The original dataset is not duplicated
in the archive; extract it beside `retail_olap_dirty_dataset/`.

| Notebook | Questions | Approach |
|---|---:|---|
| [01_spark_sql_500_questions.ipynb](01_spark_sql_500_questions.ipynb) | 500 | Spark SQL through `spark.sql(...)` |
| [02_pyspark_500_questions.ipynb](02_pyspark_500_questions.ipynb) | 500 | PySpark DataFrame API and native functions |
| [03_pandas_100_questions.ipynb](03_pandas_100_questions.ipynb) | 100 | Pandas transformations and bounded chunking |
| [04_polars_100_questions.ipynb](04_polars_100_questions.ipynb) | 100 | Polars expressions and lazy transformations |

Every exercise occupies its own **code cell**. Its comments contain one question,
its expected output grain, source starting points, framework requirements, and a
verification goal. Write your solution below the comments. There are no worked
answers. Running an untouched notebook executes only the setup/catalog cells.

Spark SQL and PySpark cover the same 500 distinct business cases. Pandas and Polars
cover the same selected 100 cases: four from each of the 25 topics. This deliberate
parity lets you solve a business problem using different APIs. There are **1,200
question cells across the four notebooks**, not 1,200 different business scenarios.
Each question has a workbook ID and a shared `Qxxx` case ID. See
[QUESTION_INDEX.csv](QUESTION_INDEX.csv) for the complete searchable index.

The curriculum targets data engineers, data analysts, and analytics engineers.
It avoids introductory SELECT/filter/count drills. Tasks require real rules,
cardinality control, temporal logic, reconciliation, uncertainty handling, and
operational or analytical interpretation. Some tasks need small synthetic edge-case
fixtures, clearly separated from the supplied source exports.

## Open and run

1. Keep this folder beside `retail_olap_dirty_dataset/`; keep `support/` beside the notebooks.
2. Select a Python 3.12 notebook kernel and install [requirements.txt](requirements.txt).
   For example, run `python -m pip install -r practice_notebooks/requirements.txt`
   from the dataset parent. Jupyter/VS Code also needs an installed Python kernel;
   install `ipykernel` in your chosen environment if one is not already available.
3. Spark needs Java 17 or later; verification used Java 21. Local Spark opens a
   localhost socket. Plain Apache Spark is sufficient: no Snowflake, PostgreSQL,
   DuckDB, Delta Lake, or external service is required.
4. Execute the three setup/catalog code cells at the top, then solve the exercises.
   Spark registers raw temporary views. Pandas/Polars expose `tables["table_name"]`.
5. To move the files, set `RETAIL_PRACTICE_ROOT` to this folder and optionally
   `RETAIL_DATASET_ROOT` to the folder containing the source `data/` and `docs/`.

The notebooks resolve paths from the current directory and ancestors. They do not
install packages automatically, mutate source files, or run expensive answers on
Run All. Write experiment outputs to a new directory under `practice_notebooks/work/`.

CSV columns remain strings and preserve blanks and literal null markers. Spark
uses explicit string leaves inside parsed JSON; Pandas and Polars retain native
JSON scalar types. Every reader retains raw JSON, and malformed records go to a
separate quarantine table. For JSON parsing questions, begin from the `_raw` table
rather than treating the supplied parser as your answer.

Pandas tables load on first access. Polars CSV tables are lazy scans; its JSON
reader parses bounded batches eagerly before exposing a LazyFrame. Do not load
all wide tables or raw payloads into memory at once. For debugging, use
`RetailTables("pandas", DATASET_ROOT, years=[2025])` or the equivalent Polars reader,
then restore `years=None` for full-data answers. `tables.clear()` releases cached
references; also delete your own references when freeing memory.
`iter_pandas_csv(...)` provides a CSV chunk iterator.

Spark defaults to `local[2]`, 768 MB driver memory, and eight shuffle partitions.
Override `RETAIL_SPARK_MASTER` and `RETAIL_SPARK_MEMORY` before setup if needed.
The session timezone setting is UTC; raw local business timestamps remain strings
and have not been converted to a real UTC instant. No timezone mapping is invented.
Spark and Pandas are used independently; Spark-to-Pandas/Arrow interoperability is
not required by these workbooks.

## Study order

The first two notebooks each contain 20 questions per topic. The Pandas and Polars
notebooks each contain four selected questions per topic.

1. Ingestion, provenance, and source contracts
2. Data quality profiling and null semantics
3. Normalization, decimal arithmetic, and geography
4. Nested JSON, arrays, and order-line grain
5. Deduplication, conflicts, and deterministic survivorship
6. Customer identity and evidence-based matching
7. Product master, aliases, and supplier relationships
8. Customer SCD2 and bitemporal reasoning
9. Store and employee temporal dimensions
10. Canonical sales facts and dimensional modeling
11. Payment attempts, retries, and reconciliation
12. Returns, partial refunds, and maturity
13. Shipments and fulfillment observability
14. Sparse inventory and stock accounting
15. Pricing, margins, and product economics
16. Customer behavior, cohorts, and retention
17. Revenue windows, growth, and time-series analytics
18. Store productivity and workforce analytics
19. Supplier exposure and procurement observability
20. Review quality and product feedback analytics
21. Promotions, experiments, and causal limits
22. Incremental pipelines, late data, and replay
23. Data contracts, reconciliation, and test design
24. Query plans, memory, and scalable execution
25. Integrated marts and engineering capstones

Work in sequence to reuse your own staging models, or build required intermediates
inside an individual exercise. A source list is a starting point; the full raw
catalog is available whenever another table is required. No cleaned dimensions,
resolved identity mapping, or prebuilt financial mart is assumed.

## Actual dataset analysis

The full scan covers all **77 data files**, **23 logical tables**, and
**508,044,895 bytes**. It counts **1,778,771 source records**, including **169
malformed e-commerce JSON lines**. The **122,691 valid raw order documents** contain
**337,578 item elements** and **221,003 tracking events**, before resend deduplication.
CSV headers are excluded from record counts. Counts differ from some approximate
figures in the original README; measured files are the reference here.

See [reports/DATASET_ANALYSIS.md](reports/DATASET_ANALYSIS.md) for table counts,
measured anomalies, and interpretation. Supporting machine-readable reports are:

- `reports/file_manifest.json`: every source file, size, record count, and SHA-256 digest.
- `reports/column_profile.json`: every observed CSV/scalar JSON path, null-marker
  counts, numeric extrema and negatives, and ISO-date-prefix extrema. A missing
  parent struct is not counted as a null in every child field. Nested item/event
  structure is profiled separately in `dataset_profile.json`.
- `reports/dataset_profile.json`: full-scan totals, raw-key repetition, nested array
  counts, status domains, and selected measured defects.
- `reports/*_loader_verification.json`: observed integration-check results.
- `reports/notebook_verification.json`: notebook structure, exact question counts,
  scaffold execution, and source-file integrity checks.

The audit is descriptive. It is not an entity-resolution answer key or a completed
business transformation. Raw-key repeats are candidate versions, not proof that
records should be merged. Date profiling uses ISO date prefixes, not full timezone
validation. Distinguish approximate documentation injection rates from actual counts.

The business window is 2019-01-01 through 2026-09-15. Guest checkouts and anonymous
reviews are valid. Customer identity can remain UNRESOLVED. Supplier bridges are
many-to-many. Shipments have no shipped-unit quantities. Inventory is sparse,
periodic observation, not a daily-complete stock ledger. No actual FX table,
purchase orders, payroll hours, historical cost series, or timezone crosswalk is
supplied. Questions requiring them ask for labeled scenarios/proxies or a clear
observability limitation. These are exercise rules, not claims about real tax law
or accounting policy.

## Verification and regeneration

Verification covers notebook format, exact counts and unique IDs, syntax, setup
execution, raw reader row counts for every table, JSON quarantine/item counts,
representative value fidelity, and unchanged source-file digests. Unsolved business
answers are not executed or asserted to pass.

The authored curriculum is `support/cases.txt`; `support/question_bank.json` is its
machine-readable form. To regenerate and verify with the required packages:

```bash
python practice_notebooks/support/profile_dataset.py
python practice_notebooks/support/build_notebooks.py
python practice_notebooks/support/verify_notebooks.py
python practice_notebooks/support/check_local_loaders.py pandas
python practice_notebooks/support/check_local_loaders.py polars
SPARK_LOCAL_IP=127.0.0.1 python practice_notebooks/support/check_spark_loader.py
```

The standard notebook verifier executes the Pandas/Polars scaffolds and uses the
recorded Spark integration evidence. To additionally execute both Spark notebook
scaffolds in a local session, run `verify_notebooks.py --execute-spark`; it needs
localhost socket permission. It writes a fresh verification report each run.

Reader behavior was checked against the official
[Apache Spark CSV documentation](https://spark.apache.org/docs/latest/sql-data-sources-csv.html),
[Spark from_json API](https://spark.apache.org/docs/latest/api/python/reference/pyspark.sql/api/pyspark.sql.functions.from_json.html),
[Pandas CSV API](https://pandas.pydata.org/docs/reference/api/pandas.read_csv.html), and
[Polars CSV API](https://docs.pola.rs/api/python/stable/reference/api/polars.read_csv.html).
The exact locally verified package versions are pinned in `requirements.txt`.
