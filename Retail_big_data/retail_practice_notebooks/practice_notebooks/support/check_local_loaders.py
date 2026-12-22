"""Full-source count and representative value-fidelity checks for local adapters."""
import argparse
import csv
import gc
import json
from collections import Counter
from pathlib import Path
from retail_data import RetailTables

parser=argparse.ArgumentParser();parser.add_argument('engine',choices=['pandas','polars']);args=parser.parse_args()
BASE=Path(__file__).resolve().parents[1]
profile=json.loads((BASE/'reports'/'dataset_profile.json').read_text())
tables=RetailTables(args.engine)
result={'engine':args.engine,'tables':{},'checks':{}}
if args.engine=='pandas':
    import pandas as pd
    result['version']=pd.__version__
else:
    import polars as pl
    result['version']=pl.__version__
output=BASE/'reports'/f'{args.engine}_loader_verification.json'
for name,expected in profile['tables'].items():
    frame=tables[name]
    if args.engine=='polars':
        # Materialize CSV columns too, so count pushdown cannot hide a reader error.
        data=frame.collect()
        count=data.height
    else:
        data=frame
        count=len(data)
    target=expected['valid_rows']
    result['tables'][name]={'observed':count,'expected':target,'passed':count==target}
    if name in {'store_master','promotions','warehouse_master','product_alias_crosswalk'}:
        original=[]
        headers=None
        for path in tables.files[name]:
            with path.open(encoding='utf-8',newline='') as handle:
                reader=csv.DictReader(handle);headers=reader.fieldnames
                original.extend(tuple(row[c] for c in headers) for row in reader)
        actual=list(data.select(headers).iter_rows()) if args.engine=='polars' else list(data[headers].itertuples(index=False,name=None))
        result['checks'][name+'_value_fidelity']={'rows':len(original),'passed':Counter(original)==Counter(actual)}
    if name=='ecommerce_orders':
        if args.engine=='polars':
            item_count=data.select(pl.col('order').struct.field('items').list.len().sum()).item()
        else:
            item_count=sum(len(order.get('items') or []) for order in data['order'])
        result['checks']['nested_items']={'observed':item_count,'expected':profile['ecommerce_nested']['item_rows'],'passed':item_count==profile['ecommerce_nested']['item_rows']}
    print(name,count,'PASS' if count==target else 'FAIL',flush=True)
    output.write_text(json.dumps(result,indent=2)+'\n')
    del data,frame
    tables.clear();gc.collect()
for suffix,expected in [('raw',122860),('quarantine',169)]:
    frame=tables['ecommerce_orders_'+suffix]
    count=frame.select(pl.len()).collect().item() if args.engine=='polars' else len(frame)
    result['checks']['json_'+suffix]={'observed':count,'expected':expected,'passed':count==expected}
    print('json_'+suffix,count,flush=True)
    del frame;tables.clear();gc.collect()
result['passed']=all(t['passed'] for t in result['tables'].values()) and all(c['passed'] for c in result['checks'].values())
output.write_text(json.dumps(result,indent=2)+'\n')
assert result['passed'],result
print('ALL',args.engine.upper(),'LOADER CHECKS PASSED',flush=True)
