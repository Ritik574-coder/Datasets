"""Validate workbook counts, structure, runnable scaffolds, and source integrity."""
from __future__ import annotations
import argparse
import ast
import contextlib
import csv
import hashlib
import importlib.metadata
import io
import json
import os
from collections import Counter
from pathlib import Path
import nbformat

BASE=Path(__file__).resolve().parents[1]
EXPECTED={
 '01_spark_sql_500_questions.ipynb':500,
 '02_pyspark_500_questions.ipynb':500,
 '03_pandas_100_questions.ipynb':100,
 '04_polars_100_questions.ipynb':100,
}


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument('--execute-spark',action='store_true')
    args=parser.parse_args()
    report={'scope':'Question-only workbook structure and raw ingestion scaffolds. Business exercise answers are intentionally unsolved.','packages':{p:importlib.metadata.version(p) for p in ['nbformat','pandas','polars','pyspark']},'notebooks':{},'checks':{}}
    case_orders={}
    for name,count in EXPECTED.items():
        book=nbformat.read(BASE/name,as_version=4)
        nbformat.validate(book)
        questions=[c for c in book.cells if 'question' in c.metadata.get('tags',[])]
        assert len(questions)==count,(name,len(questions))
        assert len({c.metadata.exercise.question_id for c in questions})==count
        assert len({c.metadata.exercise.case_id for c in questions})==count
        assert len({c.metadata.exercise.title for c in questions})==count
        case_orders[name]=[c.metadata.exercise.case_id for c in questions]
        distribution=Counter(c.metadata.exercise.module for c in questions)
        assert len(distribution)==25
        assert set(distribution.values())==({20} if count==500 else {4})
        for cell in book.cells:
            if cell.cell_type=='code':
                tree=ast.parse(cell.source)
                assert cell.execution_count is None and cell.outputs==[]
                if 'question' in cell.metadata.get('tags',[]):
                    assert cell.source.count('Question:')==1
                    assert len(tree.body)==0,'Unexpected worked answer in question cell'
        state={}
        log=io.StringIO()
        engine=book.metadata.retail_practice.framework
        run_setup=engine not in {'spark_sql','pyspark'} or args.execute_spark
        if run_setup:
            # Keep local verification bounded; users can override their own notebook settings.
            os.environ.setdefault('RETAIL_SPARK_MEMORY','512m')
            try:
                with contextlib.redirect_stdout(log):
                    for cell in book.cells:
                        if cell.cell_type=='code' and 'setup' in cell.metadata.get('tags',[]):
                            exec(compile(cell.source,f'{name}:{cell.id}','exec'),state)
            finally:
                if 'spark' in state:
                    state['spark'].stop()
            setup='executed successfully'
        else:
            evidence=json.loads((BASE/'reports'/'spark_loader_verification.json').read_text())
            assert evidence['passed']
            setup='not re-executed; shared loader full-source integration evidence passed'
        report['notebooks'][name]={'question_count':len(questions),'topics':len(distribution),'questions_per_topic':sorted(set(distribution.values())),'format_valid':True,'all_code_syntax_valid':True,'unique_question_ids':True,'one_question_per_exercise_cell':True,'no_worked_solutions':True,'scaffold':setup,'scaffold_output_preview':log.getvalue().splitlines()[:5],'passed':True}
        print(name,count,setup,flush=True)
    report['checks']['spark_case_parity']=case_orders[list(EXPECTED)[0]]==case_orders[list(EXPECTED)[1]]
    report['checks']['local_case_parity']=case_orders[list(EXPECTED)[2]]==case_orders[list(EXPECTED)[3]]
    with (BASE/'QUESTION_INDEX.csv').open(newline='') as handle:
        index=list(csv.DictReader(handle))
    report['checks']['index_rows']=len(index)==1200
    for name,count in EXPECTED.items():
        assert sum(r['workbook']==name for r in index)==count
    manifests=json.loads((BASE/'reports'/'file_manifest.json').read_text())
    changed=[]
    root=BASE.parent/'retail_olap_dirty_dataset'
    for entry in manifests:
        digest=hashlib.sha256()
        with (root/entry['path']).open('rb') as handle:
            while block:=handle.read(1024*1024):
                digest.update(block)
        if digest.hexdigest()!=entry['sha256']:
            changed.append(entry['path'])
    report['checks']['source_files_unchanged']={'checked_files':len(manifests),'changed_files':changed,'passed':not changed}
    reader_results={}
    for engine in ['spark','pandas','polars']:
        path=BASE/'reports'/f'{engine}_loader_verification.json'
        if path.exists():
            evidence=json.loads(path.read_text())
            reader_results[engine]={'passed':evidence.get('passed',False),'tables_checked':len(evidence.get('tables',{})),'version':evidence.get('version')}
        else:
            reader_results[engine]={'passed':False,'error':'verification report missing'}
    report['reader_integrations']=reader_results
    report['passed']=all(b['passed'] for b in report['notebooks'].values()) and report['checks']['spark_case_parity'] and report['checks']['local_case_parity'] and report['checks']['index_rows'] and not changed and all(r['passed'] for r in reader_results.values())
    (BASE/'reports'/'notebook_verification.json').write_text(json.dumps(report,indent=2)+'\n')
    assert report['passed'],report
    print('ALL NOTEBOOK AND SOURCE-INTEGRITY CHECKS PASSED',flush=True)

if __name__=='__main__': main()
