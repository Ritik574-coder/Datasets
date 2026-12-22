# Beginner and junior Spark SQL practice

**14 separate Jupyter notebooks. 310 questions. All instructions are in English.**
Each of the 13 core topics contains **20 questions**. Window functions have **50**.
These notebooks start with simple SQL and progress to small junior-level tasks.
You do not need to solve the older advanced workbook first.

To copy everything together, use the [portable ZIP](../junior_spark_sql.zip).
Extract it and keep the `junior_spark_sql/` folder intact.

Each question has a task, expected output grain, an optional hint and a blank code
cell. Notebooks contain no worked answers. Optional reference SQL is in
`support/curriculum.py` for checking your work **after** attempting the exercises.

## Study order

| Order | Separate notebook | Questions |
|---:|---|---:|
| 1 | [SELECT, sorting and DISTINCT](01_select_sort_distinct.ipynb) | 20 |
| 2 | [WHERE and logical filters](02_where_filters.ipynb) | 20 |
| 3 | [Aggregate functions](03_aggregate_functions.ipynb) | 20 |
| 4 | [GROUP BY and HAVING](04_group_by_having.ipynb) | 20 |
| 5 | [String functions](05_string_functions.ipynb) | 20 |
| 6 | [Numbers and safe casting](06_numbers_and_casting.ipynb) | 20 |
| 7 | [NULL handling and CASE](07_nulls_and_case.ipynb) | 20 |
| 8 | [Dates and calendar functions](08_date_functions.ipynb) | 20 |
| 9 | [Joins and row-count control](09_joins.ipynb) | 20 |
| 10 | [Subqueries and EXISTS](10_subqueries.ipynb) | 20 |
| 11 | [CTEs and temporary views](11_ctes_and_temp_views.ipynb) | 20 |
| 12 | [UNION, INTERSECT and EXCEPT](12_set_operations.ipynb) | 20 |
| 13 | [Basic data cleaning and duplicate checks](13_basic_data_cleaning.ipynb) | 20 |
| 14 | [Window functions](14_window_functions.ipynb) | **50** |
| | **Total** | **310** |

See [QUESTION_INDEX.md](QUESTION_INDEX.md) for every question in one searchable list.
This is a foundational syllabus; advanced streaming, SCD2, tuning and financial
reconciliation remain in the original [advanced practice set](../practice_notebooks/README.md).

## Set up once

Use Python **3.12** and Java **21**, the verification environment for this bundle.
Create an environment from this `junior_spark_sql` folder:

```bash
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
python -m ipykernel install --user --name junior-spark-sql --display-name "Junior Spark SQL"
```

Open a notebook in VS Code or Jupyter and select the **Junior Spark SQL** kernel.
In Jupyter, launch with that environment or install Jupyter in it if needed.
Run the two setup cells at the top. The window notebook has a third setup cell
showing its complete 16-row input. If you see `ModuleNotFoundError: pyspark`, check
that the selected kernel is the environment where you installed requirements.
If Spark cannot start, check `java -version`, your JAVA_HOME and local socket access.

The bundle includes its own small sample; you do not have to load the full dataset.
Keep `support/` and `data/` next to the notebooks when copying the folder.
From another working directory, set `JUNIOR_SPARK_SQL_ROOT` to this folder before setup.
For example, set it in an extra cell with `os.environ["JUNIOR_SPARK_SQL_ROOT"] = "/path/to/junior_spark_sql"`.

## Solve a question

1. Read the task and expected output grain.
2. Inspect the relevant view with `spark.table("sales").printSchema()`.
3. Write your answer in the blank code cell:

```python
result = spark.sql("""
    -- Write your SQL here.
""")
result.show(20, truncate=False)
```

4. Check NULLs, duplicate rows, tie handling and requested ordering.
5. Open the hint if needed. Compare with reference SQL only after trying yourself.

Questions are independent. No question requires a previous answer to exist.
An untouched **Run All** runs setup and leaves answer cells empty.
Keep one Spark kernel active at a time on a small-memory laptop. A kernel restart
removes temporary views, so rerun setup. Shut down the old kernel when switching
environments; call `spark.stop()` when you finish.

Try five questions per study session. For windows, start with questions 1–20,
continue with 21–39, and treat 40–50 as optional junior stretch practice.
The first topics use small, direct queries. Later topics combine only a few ideas.

## Understand the sample

There are **500 raw sale lines**, with smaller product, store, CRM, payment and
review extracts. They come from your supplied fictional retail dataset. Raw strings
are available for cleaning practice, while typed views use safe numeric/date parsing.
The window notebook uses a clearly labeled **synthetic 16-row fixture**, with ties,
a zero and a NULL amount so you can reason through the answers by hand.

[DATA_GUIDE.md](DATA_GUIDE.md) documents every view, source selection and simplification.
The first-rows sample is not representative of the business. Product and store
dimensions use first sampled extracts for easy unique-key joins, not historical
survivorship rules. Sales-to-CRM customer identity is not resolved. Payment retries
remain separate. Keep monetary aggregates separated by currency; product catalogue
prices and costs are USD. Empty exception results are allowed and are not failures.

## Verification and regeneration

From the dataset parent folder, after installing requirements:

```bash
python junior_spark_sql/support/build_notebooks.py
python junior_spark_sql/support/verify_notebooks.py
SPARK_LOCAL_IP=127.0.0.1 python junior_spark_sql/support/verify_notebooks.py --execute-spark
python junior_spark_sql/support/build_bundle.py
```

The first verification command checks notebook format, Python syntax, exact question
counts, unique prompts/IDs and empty answer cells. Integration verification executes
every cell of all untouched notebooks in a shared Spark session, runs all 310
reference queries and checks sample counts, join cardinality and hand-calculated
window examples. It does not claim that unattempted learner answers are correct.
Reports are in `reports/`; a structure-only run writes a separate report.

The optional `support/prepare_sample.py` rebuilds the extract from the original
`../retail_olap_dirty_dataset/data/` CSVs. You do not need it for normal practice.
No script modifies the source CSVs or creates persistent SQL tables.

Official references: [Spark SQL functions](https://spark.apache.org/docs/4.3.0/sql-ref-functions-builtin.html)
and [window functions](https://spark.apache.org/docs/4.3.0/sql-ref-syntax-qry-select-window.html).
