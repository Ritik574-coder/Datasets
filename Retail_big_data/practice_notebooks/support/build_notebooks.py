"""Build four question-only workbooks from the authored 500-case curriculum."""
from __future__ import annotations
import csv
import json
import textwrap
from collections import Counter
from pathlib import Path

BASE = Path(__file__).resolve().parents[1]
SUPPORT = BASE / 'support'

ENGINES = {
    'spark_sql': {'title':'Spark SQL','prefix':'SQL','count':500,'file':'01_spark_sql_500_questions.ipynb'},
    'pyspark': {'title':'PySpark DataFrame API','prefix':'PS','count':500,'file':'02_pyspark_500_questions.ipynb'},
    'pandas': {'title':'Pandas','prefix':'PD','count':100,'file':'03_pandas_100_questions.ipynb'},
    'polars': {'title':'Polars','prefix':'PL','count':100,'file':'04_polars_100_questions.ipynb'},
}
MODULE_CHECKS = {
    1:'Reconcile physical records and dispositions; retain original files and raw payloads.',
    2:'State eligible denominators and preserve overlapping defects and legitimate null cases.',
    3:'Keep raw values, typed values, and parse/range statuses; never invent missing evidence.',
    4:'Reconcile order, item, event, and token grains independently; retain array positions.',
    5:'Prove deterministic survivors, conflict visibility, and raw-to-survivor conservation.',
    6:'Retain candidates/evidence/confidence; leave ambiguous identities UNRESOLVED.',
    7:'Respect alias effective dates and product generations; control bridge fanout.',
    8:'Use positive half-open SCD intervals and prove point-in-time join multiplicity.',
    9:'Respect employment/store history; expose unknown prehistory and interval conflicts.',
    10:'Prove line/order key uniqueness and reconcile measures at their declared grains.',
    11:'Preserve payment attempts; separate successful receipts, order sales, and settlement uncertainty.',
    12:'Keep distinct partial events; validate cumulative units and mature return horizons.',
    13:'Keep shipment and SKU-token grains separate; never infer shipped quantities.',
    14:'Separate sparse observed snapshots from carried estimates and movement proxies.',
    15:'State tax/currency/cost bases; distinguish observed inputs from margin assumptions.',
    16:'Exclude guest technical keys from person counts and require comparable follow-up.',
    17:'Use explicit calendar windows, complete-period flags, and safe denominator handling.',
    18:'State comparable store/employee populations and uncertainty in operational proxies.',
    19:'Reconcile supplier allocations and label static-bridge and procurement assumptions.',
    20:'Preserve review eligibility and coverage; suspicious patterns are evidence, not fraud proof.',
    21:'Validate promotion eligibility and nonstacking; descriptive comparisons are not causal effects.',
    22:'Use isolated local outputs and prove replay/full-refresh equivalence where requested.',
    23:'Return offending keys and expected versus actual values; include meaningful edge cases.',
    24:'Check identical typed results before comparing plans, elapsed time, memory, or file layouts.',
    25:'Publish components, quality evidence, lineage, and declared limits alongside the final mart.',
}
FRAMEWORK_FOCUS = {
    'spark_sql': {
        'default':'Use Spark SQL CTEs/views for relational transformations. Python is allowed for I/O, fixtures, timing, and bounded orchestration.',
        'temporal':'Use Spark SQL windows and explicit interval joins; check temporal match counts before aggregating.',
        'nested':'Use Spark SQL struct/array expressions and positional expansion; keep header and child aggregates separate.',
        'performance':'Use Spark SQL EXPLAIN FORMATTED and SQL result controls. Benchmark only bounded local work.',
    },
    'pyspark': {
        'default':'Use PySpark DataFrame transformations and built-in functions. Keep detailed data distributed; do not solve via spark.sql or toPandas.',
        'temporal':'Use PySpark Window specifications and DataFrame interval joins with explicit match-count controls.',
        'nested':'Use PySpark struct/array functions and positional expansion, preserving raw JSON and nested-child grains.',
        'performance':'Use DataFrame.explain(mode="formatted") and distributed controls; compare plans before materializing results.',
    },
    'pandas': {
        'default':'Use Pandas vectorized transformations. Validate merge cardinality; use chunks where a full intermediate would exceed memory.',
        'temporal':'Use sorted Pandas timelines and interval/as-of logic with group boundaries and explicit multiplicity checks.',
        'nested':'Use Pandas normalization/explode logic with positional keys; retain raw payloads and parent records.',
        'performance':'Use bounded Pandas benchmarks, memory_usage(deep=True), and chunked sufficient statistics where appropriate.',
    },
    'polars': {
        'default':'Use Polars expressions and LazyFrames for transformations; collect only final or bounded diagnostic results. Avoid Pandas conversion.',
        'temporal':'Use sorted Polars expressions/windows and interval/as-of logic with explicit grouping and boundary checks.',
        'nested':'Use Polars struct/list expressions and positional keys; preserve independent nested-child grains.',
        'performance':'Use LazyFrame.explain() and bounded execution/memory evidence; verify optimization and identical result controls.',
    },
}
ROLE_MAP = {
    'Data engineer':{1,2,3,4,5,6,7,8,9,10,11,12,13,14,22,23,24,25},
    'Data analyst':{2,11,12,13,14,15,16,17,18,19,20,21,25},
    'Analytics engineer':{2,3,5,6,7,8,9,10,11,12,14,15,16,17,18,19,20,21,22,23,25},
}


def parse_cases():
    cases=[]; modules=[]; current=None
    for line in (SUPPORT/'cases.txt').read_text().splitlines():
        if line.startswith('## '):
            number,title,sources=line[3:].split(' | ')
            current={'number':int(number),'title':title,'sources':sources.split(',')}
            modules.append(current)
        elif line.strip():
            title,task,grain=line.split(' | ')
            cases.append({'case_id':f'Q{len(cases)+1:03d}','module':current['number'],
                          'module_title':current['title'],'sources':current['sources'],
                          'title':title,'task':task,'deliverable':grain})
    assert len(cases)==500
    assert all(v==20 for v in Counter(c['module'] for c in cases).values())
    assert len({c['task'] for c in cases})==500
    assert len({c['title'] for c in cases})==500
    return cases,modules


def md_cell(source,cell_id):
    return {'cell_type':'markdown','id':cell_id,'metadata':{},'source':source.splitlines(keepends=True)}


def code_cell(source,cell_id,metadata=None):
    return {'cell_type':'code','id':cell_id,'metadata':metadata or {},'execution_count':None,'outputs':[], 'source':source.splitlines(keepends=True)}


BOOTSTRAP = '''# Run this cell once before solving exercises.
import os
import sys
from pathlib import Path

# Run from the dataset parent, practice_notebooks/, or support/.
# Else set RETAIL_PRACTICE_ROOT to the folder containing these four notebooks.
start = Path(os.environ.get("RETAIL_PRACTICE_ROOT", Path.cwd())).resolve()
candidates = [p / "practice_notebooks" for p in (start, *start.parents)]
candidates += [start, *start.parents]
PRACTICE_ROOT = next((p for p in candidates if (p / "support" / "retail_data.py").is_file()), None)
if PRACTICE_ROOT is None:
    raise FileNotFoundError("Set RETAIL_PRACTICE_ROOT to your practice_notebooks folder.")
sys.path.insert(0, str(PRACTICE_ROOT / "support"))
from retail_data import find_dataset, catalog, manifest, BUSINESS_START, AS_OF_DATE
DATASET_ROOT = find_dataset()
SOURCE_CATALOG = catalog(DATASET_ROOT)
print("Dataset:", DATASET_ROOT)
print("Business period:", BUSINESS_START, "through", AS_OF_DATE)
print("Logical tables:", len(SOURCE_CATALOG))
'''
SPARK_SETUP = '''# Raw CSV values remain strings. Valid JSON is nested; malformed JSON is quarantined.
from pyspark.sql import SparkSession, functions as F, types as T, Window
from retail_data import load_spark

os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
spark = (SparkSession.builder
         .appName("Retail engineering practice")
         .master(os.environ.get("RETAIL_SPARK_MASTER", "local[2]"))
         .config("spark.driver.memory", os.environ.get("RETAIL_SPARK_MEMORY", "768m"))
         .config("spark.sql.shuffle.partitions", "8")
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.ui.enabled", "false")
         .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
tables = load_spark(spark, DATASET_ROOT)
print("Spark", spark.version, "| registered views:", len(tables))
print("Sample schema:")
tables["pos_sales"].printSchema()
# Spark SQL: spark.sql("SELECT ... FROM pos_sales")
# PySpark:   tables["pos_sales"].select(...)
# Session UTC is an execution setting; raw local timestamps have NOT been converted.
# Keep writes in a new folder under PRACTICE_ROOT / "work", never under source data/.
'''
PANDAS_SETUP = '''import pandas as pd
from decimal import Decimal
from retail_data import RetailTables, iter_pandas_csv

# All years are available. Tables load on first access; avoid loading everything at once.
tables = RetailTables("pandas", DATASET_ROOT)
print("Pandas", pd.__version__, "| available tables:", len(tables.keys()))
print("Use tables['pos_sales'] or another catalog name inside your answer.")
# For debugging only: RetailTables("pandas", DATASET_ROOT, years=[2025])
# Restore years=None for full-data results. Clear cached tables with tables.clear().
# JSON documents remain nested Python objects; _raw_json retains the original payload.
# iter_pandas_csv("pos_sales", DATASET_ROOT) provides 50,000-row CSV chunks.
'''
POLARS_SETUP = '''import polars as pl
from decimal import Decimal
from retail_data import RetailTables

# CSV scans are lazy; JSON is parsed eagerly in bounded batches, then exposed as lazy.
tables = RetailTables("polars", DATASET_ROOT)
print("Polars", pl.__version__, "| available tables:", len(tables.keys()))
print("Use tables['pos_sales'] (a LazyFrame) inside your answer.")
# For debugging only: RetailTables("polars", DATASET_ROOT, years=[2025])
# Restore years=None for full-data results. Clear cached tables with tables.clear().
# Nested JSON uses structs/lists. _raw_json retains the original payload.
# Keep transformations lazy; collect final results or bounded diagnostics.
'''


def comment(text):
    return '\n'.join('# '+line if line else '#' for line in textwrap.wrap(text,width=106))


def make_notebook(engine,config,cases,modules,profile):
    selected=cases if config['count']==500 else [c for i,c in enumerate(cases) if i%20 in {0,6,12,19}]
    assert len(selected)==config['count']
    intro=f'''# Retail data engineering practice — {config['title']}

**{len(selected)} intermediate-to-advanced questions. One question per exercise code cell.**
Each cell includes the task, expected output grain, a correctness check, and space for your answer.
Question cells contain comments only: Run All does not execute unfinished solutions.
The only executable starter cells locate the dataset and initialize raw-data access.

## Scope and study method

- This is a **question workbook**, with no worked transformation solutions or answer key.
- Spark SQL and PySpark share the same **500 distinct business cases** for API-to-API practice.
  Pandas and Polars each cover the same **100 selected cases**, four from every topic group.
  `Case Qxxx` links equivalent challenges across workbooks; each workbook has its own question IDs.
- Reuse helpers you write, or derive intermediates from raw tables in an individual answer.
  No cleaned tables, identity crosswalk, SCD dimensions, or sales marts are supplied by the loader.
- Read `../retail_olap_dirty_dataset/docs/05_grain_definitions.md`, then the business rules and
  identifier guidance. The raw files and measured audit take precedence over approximate README counts.
- Measured input: **{profile['file_count']} files**, **{profile['table_count']} logical tables**,
  **{profile['total_source_records']:,} source records**, **{profile['invalid_json_records']} malformed JSON lines**,
  and **{profile['ecommerce_nested']['item_rows']:,} item elements in valid raw order documents** before deduplication.

## Shared business contract

Use a reproducible **2019-01-01 through 2026-09-15** business window and **2026-09-15** default cutoff.
Use a different explicit historical cutoff when a question requests one. Preserve raw dates outside the window in
exceptions. Calendar comparisons require complete periods or explicitly aligned partial periods.

Keep monetary amounts separated by currency. No FX table is supplied: define a clearly labeled synthetic scenario
only when needed. Keep tax-inclusive charged amounts distinct from tax-exclusive sales. Do not stack promotion and
line discounts. Only valid SUCCESS attempts count toward recognized receipts under the dataset's stated rule.

Deduplicate extracts at their actual business grain. Preserve independent payment attempts, split shipments,
and distinct partial returns. Build half-open SCD intervals. Never force ambiguous customer matches.
Guest checkout, anonymous reviews, and the UAE postal-code convention are legitimate cases.

Inventory is sparse periodic observation, not daily movement data. Shipments have SKU lists and no quantities.
There are no actual procurement orders, payroll hours, observed FX rates, complete timezone mapping, or historical
cost series. Label proxies/assumptions and unsupported conclusions. Create fixtures only in a new local work folder;
never change the supplied source exports.

## Environment

Use Python 3.12 and install the packages in `requirements.txt` into your notebook kernel.
Spark notebooks also need Java 17 or later; verification used Java 21.
A terminal example from this folder is `python -m pip install -r requirements.txt`.
For another kernel, use `%pip install -r /absolute/path/to/practice_notebooks/requirements.txt`.
Restart the kernel after installation. Local Spark needs permission to open a localhost socket.

Keep this folder's `support/` and `reports/` beside the notebooks. Set `RETAIL_PRACTICE_ROOT` or
`RETAIL_DATASET_ROOT` if you move the workbooks. CSV inputs are strings with null tokens preserved.
Spark JSON scalars use explicit string leaves; Pandas/Polars JSON retains native scalar types.
All engines retain `_raw_json` and quarantine invalid documents without repair.

## Assessment

A complete answer states its grain and policies, implements the transformation, returns the requested result,
and verifies key uniqueness/cardinality, typed totals, and relevant edge cases. Report empty results honestly.
A question may require a small fixture when the supplied data has no example of an edge case.
General correctness guidance is not a hidden numerical answer key.

## Topic groups

'''
    summary=[]
    for module in modules:
        local=[i+1 for i,c in enumerate(selected) if c['module']==module['number']]
        intro+=f"- {config['prefix']}-{local[0]:03d}–{config['prefix']}-{local[-1]:03d}: {module['title']}\n"
    cells=[md_cell(intro,'workbook-guide'),code_cell(BOOTSTRAP,'bootstrap',{'tags':['setup']}),
           code_cell(SPARK_SETUP if engine in {'spark_sql','pyspark'} else PANDAS_SETUP if engine=='pandas' else POLARS_SETUP,'engine-setup',{'tags':['setup']}),
           code_cell('''# Catalog names match raw temp views (Spark) and tables[...] (Pandas/Polars).
# Access the full observed CSV schemas here before selecting columns.
for name, info in SOURCE_CATALOG.items():
    print(name, "|", info["files"], "file(s)", "|", info["columns"] or "nested JSON; inspect parsed schema")
# JSON extras: ecommerce_orders_raw, ecommerce_orders_quarantine,
# ecommerce_customers_raw, ecommerce_customers_quarantine.
# Spark has _file_path; Pandas/Polars JSON also has a physical _line_number.
''','source-catalog',{'tags':['setup']})]
    for number,c in enumerate(selected,1):
        qid=f"{config['prefix']}-{number:03d}"
        roles=[role for role,groups in ROLE_MAP.items() if c['module'] in groups]
        level='Advanced' if c['module'] in {6,7,8,9,14,22,23,24,25} else 'Intermediate–advanced'
        kind='temporal' if c['module'] in {7,8,9} else 'nested' if c['module']==4 else 'performance' if c['module']==24 else 'default'
        content=f"# {qid} | Case {c['case_id']} | {level}\n"
        content+=comment(f"Topic {c['module']:02d}: {c['module_title']}")+"\n"
        content+=comment('Roles: '+', '.join(roles))+"\n#\n"
        content+=comment('Question: '+c['title'])+"\n"
        content+=comment(c['task'])+"\n#\n"
        content+=comment('Deliverable: '+c['deliverable'])+"\n"
        content+=comment('Starting sources: '+', '.join(c['sources'])+'. Use other raw catalog tables if the task requires them.')+"\n"
        content+=comment('Implementation: '+FRAMEWORK_FOCUS[engine][kind])+"\n"
        content+=comment('Verify: '+MODULE_CHECKS[c['module']])+"\n#\n"
        content+=f"# Your {config['title']} solution and evidence:\n\n"
        if engine=='spark_sql':
            content+='# result = spark.sql("""\n#     -- Write Spark SQL here.\n# """)\n'
        else:
            content+='# result = ...\n'
        meta={'tags':['question',f"module-{c['module']:02d}",level.lower().replace('–','-'),'unsolved'],
              'exercise':{'question_id':qid,'case_id':c['case_id'],'module':c['module'],'title':c['title'],'framework':engine,'difficulty':level,'roles':roles}}
        cells.append(code_cell(content,qid.lower(),meta))
        summary.append({'workbook':config['file'],'question_id':qid,'case_id':c['case_id'],'module':c['module'],'topic':c['module_title'],'title':c['title'],'difficulty':level,'roles':'; '.join(roles)})
    book={'nbformat':4,'nbformat_minor':5,'metadata':{'kernelspec':{'display_name':'Python 3 (retail practice)','language':'python','name':'python3'},'language_info':{'name':'python','version':'3.12.3','file_extension':'.py','mimetype':'text/x-python','pygments_lexer':'ipython3'},'retail_practice':{'framework':engine,'question_count':len(selected),'one_question_per_cell':True,'question_cell_tag':'question','solutions_included':False,'curriculum_version':'1.0','dataset_source_records':profile['total_source_records']}},'cells':cells}
    (BASE/config['file']).write_text(json.dumps(book,indent=1,ensure_ascii=False)+'\n')
    return summary


def main():
    cases,modules=parse_cases()
    profile=json.loads((BASE/'reports'/'dataset_profile.json').read_text())
    index=[]
    for engine,config in ENGINES.items():
        index.extend(make_notebook(engine,config,cases,modules,profile))
    with (BASE/'QUESTION_INDEX.csv').open('w',newline='') as handle:
        writer=csv.DictWriter(handle,fieldnames=list(index[0]));writer.writeheader();writer.writerows(index)
    (SUPPORT/'question_bank.json').write_text(json.dumps(cases,indent=2,ensure_ascii=False)+'\n')
    print('Created',len(ENGINES),'notebooks with',len(index),'question cells.')

if __name__=='__main__': main()
