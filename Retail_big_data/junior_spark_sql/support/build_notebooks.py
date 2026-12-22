"""Regenerate all 14 English question notebooks using only the standard library."""
from __future__ import annotations

import json
from pathlib import Path

from curriculum import TOPICS, all_questions

BASE = Path(__file__).resolve().parents[1]

BOOTSTRAP = '''# Run this cell first. No package installation happens automatically.
import os
import sys
from pathlib import Path

start = Path(os.environ.get("JUNIOR_SPARK_SQL_ROOT", Path.cwd())).resolve()
candidates = []
for parent in (start, *start.parents):
    candidates.extend([parent, parent / "junior_spark_sql"])
PRACTICE_ROOT = next((p for p in candidates
                      if (p / "support" / "practice_data.py").is_file()
                      and (p / "data" / "practice_sample.json").is_file()), None)
if PRACTICE_ROOT is None:
    raise FileNotFoundError("Set JUNIOR_SPARK_SQL_ROOT to your junior_spark_sql folder.")
support_path = str(PRACTICE_ROOT / "support")
if support_path not in sys.path:
    sys.path.insert(0, support_path)
from practice_data import start_spark, register_views
spark = start_spark()
views = register_views(spark)
print("Spark:", spark.version)
print("Practice folder:", PRACTICE_ROOT)
print("Views:", ", ".join(views))
'''

CATALOG = '''# Inspect column names and types before answering a question.
for view in views:
    print(view, ":", spark.table(view).dtypes)
print("Raw views: raw_sales, raw_products, raw_stores, raw_customers, raw_payments, raw_reviews")
spark.sql("SELECT 'Ready for practice' AS status, 2 + 3 AS demonstration").show()
# If you switch notebooks, use the same kernel or stop the previous kernel first.
# Restarting a kernel removes all temporary views; rerun setup after a restart.
'''


def md(source, identifier):
    return dict(cell_type='markdown', id=identifier, metadata={},
                source=source.splitlines(keepends=True))


def code(source, identifier, **metadata):
    return dict(cell_type='code', id=identifier, metadata=metadata,
                execution_count=None, outputs=[], source=source.splitlines(keepends=True))


def build():
    questions = list(all_questions())
    assert len(TOPICS) == 14
    assert len(questions) == 310
    assert [len(t['questions']) for t in TOPICS] == [20]*13 + [50]
    assert len({q['id'] for q in questions}) == len({q['task'] for q in questions}) == 310
    index = ['# Question index\n',
             'All 310 prompts are in English. Each topic has a separate notebook.\n',
             'Use the notebook order below. Reference answers are optional in '
             '`support/curriculum.py`; keep that file closed on the first attempt.\n']
    for chapter in TOPICS:
        count = len(chapter['questions'])
        is_window = count == 50
        intro = f'''# {chapter['title']}

**{count} questions | beginner to junior | English instructions | Spark SQL**

Concepts: {chapter['concepts']}.

Prerequisites: {chapter['prerequisites']}

Run the two setup cells below, then write SQL in each blank answer cell using
`result = spark.sql("""YOUR QUERY""")` followed by `result.show(20, truncate=False)`.
For a CREATE TEMP VIEW statement, run it and inspect the view with a separate SELECT.
Each question is independent: it does not depend on an earlier answer.
An untouched **Run All** runs setup only; unfinished answers are comments.

Start with questions 1–10. Try each question before opening its hint.
For a wrong result, inspect the source columns, output grain, NULL rules and joins.
SQL output order is unspecified unless the task requests ORDER BY.
Empty results are valid for some exception checks.

{'All questions in this notebook use the **16-row synthetic `window_sales` fixture**, with INR amounts. Questions 1–20 introduce ranking and previous/next rows; 21–39 introduce aggregates and frames; 40–50 are optional junior stretch practice.' if is_window else 'This notebook uses a **small extract from the supplied fictional retail dataset**, with 500 raw sale lines. The typed views simplify parsing so you can focus on SQL.'}

The extract is a first-rows learning sample, not a representative business sample.
Observed amounts include source anomalies and repeated extracts; they are not audited revenue.
Keep monetary aggregates separated by currency. Product catalogue prices and costs are USD.
Use the `products` and `stores` views for unique-key joins; use raw views for cleaning tasks.
CRM customer IDs are not mapped to POS customer IDs; do not invent that crosswalk.

See [README](README.md) for installation and [DATA_GUIDE](DATA_GUIDE.md) for schemas,
sample selection, parsing, duplicate handling and window-frame rules.
'''
        cells = [md(intro, 'introduction'), code(BOOTSTRAP, 'setup', tags=['setup']),
                 code(CATALOG, 'catalog', tags=['setup'])]
        if is_window:
            cells.append(code('''# Inspect all 16 fixture rows before starting.
spark.sql("SELECT * FROM window_sales ORDER BY store_id, sale_date, order_id").show(16, truncate=False)
''', 'window-input', tags=['setup']))
        index.append(f"\n## [{chapter['title']}]({chapter['slug']}.ipynb) — {count} questions\n")
        for i, q in enumerate(chapter['questions'], 1):
            identifier = f"JS{int(chapter['slug'][:2]):02d}-{i:02d}"
            if is_window and i in {1, 21, 40}:
                title = {1: 'Start here: ranking and previous/next rows',
                         21: 'Next: running totals, rolling calculations and value functions',
                         40: 'Optional junior stretch: distributions, frames and small combined tasks'}[i]
                cells.append(md(f'## {title}\n', f'section-{i}'))
            prompt = f'''### {identifier} — Question {i}

{q['task']}

**Expected output grain:** {q['grain']}

<details>
<summary>Hint — open after trying</summary>

{q['hint']}

</details>
'''
            cells.append(md(prompt, f'question-{identifier}'))
            cells.append(code(f'''# {identifier} — Write your Spark SQL answer below.
# result = spark.sql("""
#     -- Write your query here.
# """)
# result.show(20, truncate=False)
# Check the expected output grain and the task's NULL, tie and ordering rules.
''', f'answer-{identifier}', tags=['exercise'], question_id=identifier))
            index.append(f"- **{identifier}:** {q['task']}\n")
        cells.append(md('''## Review your work

- Did you return the requested columns and output grain?
- Did you handle NULLs, boundaries and ties as requested?
- Did a join multiply rows unexpectedly?
- Did you keep currencies separate for monetary totals?
- Can you explain the query in your own words?

Optional reference queries are in `support/curriculum.py`. Several correct SQL
formulations may produce the same answer. Try the question yourself before comparing.
When finished with Spark, run `spark.stop()` in a new cell or shut down the kernel.
''', 'review'))
        notebook = dict(cells=cells, metadata={
            'kernelspec': {'display_name': 'Python 3 (ipykernel)', 'language': 'python', 'name': 'python3'},
            'language_info': {'name': 'python', 'version': '3.12'},
            'junior_spark_sql': {'topic': chapter['slug'], 'question_count': count,
                                 'language': 'English', 'answers_in_notebook': False},
        }, nbformat=4, nbformat_minor=5)
        (BASE / f"{chapter['slug']}.ipynb").write_text(json.dumps(notebook, ensure_ascii=False, indent=1)+'\n', encoding='utf-8')
    (BASE / 'QUESTION_INDEX.md').write_text(''.join(index), encoding='utf-8')
    print('Built 14 English notebooks with 310 blank exercise cells.')


if __name__ == '__main__':
    build()
