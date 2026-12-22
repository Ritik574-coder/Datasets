"""Check notebook structure, execute setup, and optionally execute reference SQL.

Run with --execute-spark for integration checks. All work stays in session-only views.
"""
from __future__ import annotations

import argparse
import ast
import contextlib
import io
import json
import platform
from datetime import datetime, timezone
from pathlib import Path

import nbformat

from curriculum import TOPICS, all_questions

BASE = Path(__file__).resolve().parents[1]
REPORT = BASE / 'reports' / 'verification.json'


def verify(execute_spark=False):
    report = {'checked_at_utc': datetime.now(timezone.utc).isoformat(),
              'python': platform.python_version(), 'notebooks': [],
              'checks': {}, 'reference_queries': [], 'spark_executed': execute_spark,
              'scope': 'Notebook structure, setup execution and reference-query execution; '
                       'this does not mark unattempted learner answers correct.'}
    questions = list(all_questions())
    assert len(TOPICS) == 14 and len(questions) == 310
    assert len({q['id'] for q in questions}) == len({q['task'] for q in questions}) == 310
    expected_files = {f"{t['slug']}.ipynb" for t in TOPICS}
    assert {p.name for p in BASE.glob('*.ipynb')} == expected_files
    notebooks = []
    for chapter in TOPICS:
        path = BASE / f"{chapter['slug']}.ipynb"
        notebook = nbformat.read(path, as_version=4)
        nbformat.validate(notebook)
        exercises = [c for c in notebook.cells if 'exercise' in c.metadata.get('tags', [])]
        assert len(exercises) == (50 if chapter['slug'].startswith('14_') else 20)
        assert len({c.id for c in notebook.cells}) == len(notebook.cells)
        for cell in notebook.cells:
            if cell.cell_type == 'code':
                ast.parse(cell.source)
                assert cell.outputs == [] and cell.execution_count is None
        for i, cell in enumerate(exercises, 1):
            expected_id = f"JS{int(chapter['slug'][:2]):02d}-{i:02d}"
            assert cell.metadata.question_id == expected_id
            assert not ast.parse(cell.source).body, f'Solved answer in {expected_id}'
            question = chapter['questions'][i-1]
            assert any(question['task'] in c.source for c in notebook.cells if c.cell_type == 'markdown')
        report['notebooks'].append({'file': path.name, 'question_count': len(exercises),
                                     'format_valid': True, 'blank_answers': True})
        notebooks.append(notebook)
    report['checks']['exact_counts_and_unique_prompts'] = True
    report['checks']['all_notebook_python_syntax'] = True
    report['checks']['english_prompt_metadata'] = all(n.metadata.junior_spark_sql.language == 'English' for n in notebooks)
    if execute_spark:
        spark = None
        try:
            from practice_data import start_spark
            spark = start_spark()
            report['spark_version'] = spark.version
            namespace = {'__name__': '__main__'}
            # Execute every cell of every untouched notebook. Exercise cells are comments.
            # Reuse the Spark context to avoid starting fourteen JVMs.
            for notebook, item in zip(notebooks, report['notebooks']):
                with contextlib.redirect_stdout(io.StringIO()):
                    for cell in notebook.cells:
                        if cell.cell_type == 'code':
                            exec(compile(cell.source, item['file'], 'exec'), namespace)
                item['untouched_run_all_passed'] = True
                print('SETUP PASS', item['file'], flush=True)
            for name in ['sales', 'products', 'stores', 'customers', 'payments', 'reviews', 'window_sales']:
                spark.table(name).cache().count()
            sample = json.loads((BASE / 'data' / 'practice_sample.json').read_text())
            report['checks']['raw_row_counts'] = all(spark.table(name).count() == len(rows)
                                                       for name, rows in sample.items())
            report['checks']['sales_500_rows'] = spark.table('sales').count() == 500
            report['checks']['raw_blank_fidelity'] = (
                spark.sql("SELECT count(*) AS n FROM raw_sales WHERE customer_id = ''").first().n ==
                sum(r['customer_id'] == '' for r in sample['raw_sales']))
            report['checks']['unique_product_join_keys'] = spark.sql(
                'SELECT count(*) = count(DISTINCT product_id) AS ok FROM products').first().ok
            report['checks']['unique_store_join_keys'] = spark.sql(
                'SELECT count(*) = count(DISTINCT store_id) AS ok FROM stores').first().ok
            report['checks']['left_join_preserves_500_sale_rows'] = spark.sql(
                'SELECT count(*) AS n FROM sales s LEFT JOIN products p ON s.product_id=p.product_id '
                'LEFT JOIN stores t ON s.store_id=t.store_id').first().n == 500
            totals = {r.store_id: (r.orders, r.known, r.total) for r in spark.sql(
                'SELECT store_id, count(*) AS orders, count(amount) AS known, sum(amount) AS total '
                'FROM window_sales GROUP BY store_id').collect()}
            report['checks']['manual_window_totals'] = totals == {
                'S1': (6, 6, 750), 'S2': (6, 5, 720), 'S3': (4, 4, 420)}
            report['checks']['safe_invalid_cast'] = spark.sql(
                "SELECT try_cast('bad-number' AS DECIMAL(10,2)) AS value").first().value is None
            for question in questions:
                result = spark.sql(question['sql'])
                rows = result.collect()
                if question['id'] == 'JS14-06':
                    by_order = {r.order_id: r for r in rows}
                    report['checks']['manual_tie_ranking'] = (
                        by_order['W01'].amount_rank == by_order['W02'].amount_rank == 3 and
                        by_order['W04'].amount_rank == 5 and by_order['W04'].amount_dense_rank == 4)
                elif question['id'] == 'JS14-37':
                    report['checks']['last_value_respects_null'] = all(
                        r.final_order_amount is None for r in rows if r.store_id == 'S2')
                elif question['id'] == 'JS14-39':
                    report['checks']['last_value_ignores_null'] = all(
                        r.final_known_amount == 160 for r in rows if r.store_id == 'S2')
                elif question['id'] == 'JS14-44':
                    report['checks']['synthetic_exact_dedup_16_rows'] = len(rows) == 16
                elif question['id'] == 'JS14-48':
                    first = next(r for r in rows if r.order_id == 'W01')
                    report['checks']['manual_rows_vs_range'] = (first.rows_total, first.range_total) == (100, 200)
                elif question['id'] == 'JS13-20':
                    report['checks']['quantity_dispositions_sum_to_500'] = rows[0].accepted + rows[0].rejected == 500
                report['reference_queries'].append({'id': question['id'], 'executed': True,
                    'result_rows': len(rows), 'result_columns': result.columns})
                if len(report['reference_queries']) % 20 == 0:
                    print('REFERENCE QUERIES PASS', len(report['reference_queries']), '/ 310', flush=True)
            report['checks']['all_310_reference_queries_executed'] = len(report['reference_queries']) == 310
            report['checks']['created_temp_views'] = all(spark.catalog.tableExists(name) for name in (
                'junior_active_products','junior_valid_reviews','junior_store_line_counts'))
        finally:
            if spark is not None:
                spark.stop()
    else:
        report['note'] = 'Structure only; run with --execute-spark for current integration evidence.'
    assert all(report['checks'].values()), report['checks']
    report['passed'] = True
    REPORT.parent.mkdir(parents=True, exist_ok=True)
    # Keep the two scopes separate: a structure-only run cannot overwrite integration evidence.
    destination = REPORT if execute_spark else REPORT.with_name('structure_verification.json')
    destination.write_text(json.dumps(report, indent=2)+'\n', encoding='utf-8')
    print('ALL CHECKS PASSED:', destination, flush=True)


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--execute-spark', action='store_true')
    verify(parser.parse_args().execute_spark)
