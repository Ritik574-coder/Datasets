"""Full-file, standard-library audit. Does not modify the source dataset."""
from __future__ import annotations
import csv
import hashlib
import json
import re
from collections import Counter
from datetime import date
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2] / 'retail_olap_dirty_dataset'
OUT = Path(__file__).resolve().parents[1] / 'reports'
NULLISH = {'', 'null', 'n/a', 'na', 'unknown', '?', '-'}
KEYS = {
 'pos_sales': ['pos_transaction_id','line_number'], 'store_master':['store_id'],
 'promotions':['promo_code'], 'pos_loyalty_customers':['loyalty_id'],
 'crm_customers':['cust_id'], 'employee_master':['employee_id'],
 'suppliers_master':['supplier_id'], 'warehouse_master':['warehouse_id'],
 'product_master':['sku'], 'reviews':['review_id'], 'returns':['return_id'],
 'payments':['payment_id'], 'shipments':['shipment_id'],
 'inventory_snapshots':['sku','location_type','location_id','snapshot_date'],
 'bridge_product_supplier':['sku','supplier_id'], 'product_alias_crosswalk':['alias_sku'],
 'ecommerce_orders':['order.order_id'], 'ecommerce_customers':['customerId'],
}
DATE_COLUMNS = {'transaction_date','order_date','payment_date','return_date','review_date','snapshot_date','ship_date','event_date','change_date','launch_date','retired_date','opening_date','closing_date','registration_date','enrollment_date','hire_date','termination_date','accountCreatedAt','contract_start_date','contract_end_date','opened_date','delivered_date','date_of_birth','ingestion_timestamp'}
NUMERIC = {'quantity','unit_price','discount_pct','tax_amount','gross_amount','net_amount','quantity_returned','quantity_purchased_ref','refund_amount','expected_refund_amount_ref','amount','rating','helpful_votes','annual_salary_usd','unit_cost_usd','list_price_usd','inventory_value_usd','opening_stock','closing_stock','received_qty','sold_qty','returned_qty','damaged_qty','unit_supply_cost_usd','square_footage','lead_time_days','payment_terms_days','capacity_units'}

def table_name(path):
 return re.sub(r'_\d{4}$','',path.stem)

def flatten(obj, prefix=''):
 if isinstance(obj,dict):
  for k,v in obj.items():
   path=f'{prefix}.{k}' if prefix else k
   if isinstance(v,dict): yield from flatten(v,path)
   elif not isinstance(v,list): yield path,v
 else:
  yield prefix,obj

def audit():
 OUT.mkdir(exist_ok=True)
 files=[]; tables={}; anomalies=Counter(); field_stats={}; nested=Counter(); status={}
 for path in sorted((ROOT/'data').rglob('*')):
  if path.suffix not in {'.csv','.jsonl'}: continue
  name=table_name(path)
  table=tables.setdefault(name,{'files':0,'rows':0,'valid_rows':0,'invalid_json':0,'key_columns':KEYS.get(name,[]),'keys':Counter(),'schema_variants':set()})
  table['files']+=1
  raw_hash=hashlib.sha256(path.read_bytes()).hexdigest()
  info={'path':str(path.relative_to(ROOT)),'table':name,'bytes':path.stat().st_size,'sha256':raw_hash,'rows':0,'valid_rows':0,'invalid_json':0}
  with path.open(encoding='utf-8',newline='') as f:
   reader=csv.DictReader(f) if path.suffix=='.csv' else f
   if path.suffix=='.csv':
    info['columns']=reader.fieldnames
    table['schema_variants'].add(tuple(reader.fieldnames))
   for row in reader:
    info['rows']+=1; table['rows']+=1
    if path.suffix=='.jsonl':
     try: row=json.loads(row)
     except (json.JSONDecodeError,ValueError):
      info['invalid_json']+=1; table['invalid_json']+=1; continue
     if not isinstance(row,dict):
      raise ValueError(f'Non-object JSON in {path}')
     fields=dict(flatten(row))
     if name=='ecommerce_orders':
      order=row.get('order') or {}; items=order.get('items')
      nested['orders_valid_documents']+=1
      nested['orders_items_null']+=items is None
      nested['orders_items_empty']+=items==[]
      nested['item_rows']+=len(items or [])
      nested[f'item_array_length_{len(items or [])}']+=1
      nested['orders_customer_null']+=order.get('customer') is None
      customer=order.get('customer') or {}
      nested['orders_customer_address_null']+=bool(customer) and customer.get('address') is None
      tracking=((order.get('shipping') or {}).get('tracking') or {}).get('events') or []
      nested['tracking_event_rows']+=len(tracking)
      for item in items or []:
       nested['item_product_null']+=item.get('product') is None
       pricing=item.get('pricing') or {}
       for key,value in [('quantity',item.get('quantity')),('unit_price',pricing.get('unit_price')),('discount',pricing.get('discount')),('tax',pricing.get('tax'))]:
        try:
         n=float(value)
         if n<0: nested['item_negative_'+key]+=1
         if key=='quantity' and n==0: nested['item_zero_quantity']+=1
         if key=='discount' and n>100: nested['item_discount_gt_100']+=1
        except (TypeError,ValueError): nested['item_non_numeric_'+key]+=1
    else:
     if None in row: raise ValueError(f'Extra CSV columns: {path}')
     fields=row
    info['valid_rows']+=1; table['valid_rows']+=1
    if table['key_columns']:
     table['keys'][tuple(str(fields.get(k,'')) for k in table['key_columns'])]+=1
    for column,value in fields.items():
     fs=field_stats.setdefault((name,column),{'observed':0,'nullish':0,'empty_or_null':0,'literal_nullish':Counter(),'min_date':None,'max_date':None,'unparseable_iso_date':0,'numeric_negative':0,'numeric_zero':0,'numeric_min':None,'numeric_max':None,'non_numeric':0})
     fs['observed']+=1
     stripped='' if value is None else str(value).strip()
     if stripped.casefold() in NULLISH:
      fs['nullish']+=1
      if not stripped: fs['empty_or_null']+=1
      else: fs['literal_nullish'][stripped]+=1
      continue
     tail=column.split('.')[-1]
     if tail in DATE_COLUMNS:
      # The audit deliberately classifies ISO date prefixes, without repairing values.
      try: d=date.fromisoformat(stripped[:10]).isoformat()
      except ValueError: fs['unparseable_iso_date']+=1
      else:
       fs['min_date']=min(fs['min_date'] or d,d); fs['max_date']=max(fs['max_date'] or d,d)
       if tail in {'transaction_date','order_date','payment_date','return_date','review_date','snapshot_date','ship_date'}:
        if d<'2019-01-01': anomalies[name+'_business_date_before_launch']+=1
        if d>'2026-09-15': anomalies[name+'_business_date_after_end']+=1
     if tail in NUMERIC:
      try: number=float(stripped)
      except ValueError: fs['non_numeric']+=1
      else:
       fs['numeric_negative']+=number<0; fs['numeric_zero']+=number==0
       fs['numeric_min']=min(fs['numeric_min'] if fs['numeric_min'] is not None else number,number)
       fs['numeric_max']=max(fs['numeric_max'] if fs['numeric_max'] is not None else number,number)
       if tail=='discount_pct' and number>100: anomalies[name+'_discount_gt_100']+=1
       if tail=='rating' and not 1<=number<=5: anomalies[name+'_rating_outside_1_to_5']+=1
     if tail in {'order_status','payment_status','return_status','delivery_status','location_type','changed_field','event_type','alias_type'}:
      status.setdefault(name+'.'+column,Counter())[stripped]+=1
  files.append(info)
 for table in tables.values():
  keys=table.pop('keys'); table['distinct_keys']=len(keys) if table['key_columns'] else None
  table['extra_rows_at_declared_key']=sum(n-1 for n in keys.values()) if keys else None
  table['duplicated_keys']=sum(n>1 for n in keys.values()) if keys else None
  table['schema_variants']=[list(v) for v in sorted(table['schema_variants'])]
 fields=[]
 for (table,column),stat in sorted(field_stats.items()):
  stat['literal_nullish']=dict(stat['literal_nullish'])
  fields.append({'table':table,'column':column,**stat})
 summary={'dataset_root':ROOT.name,'scope':'Every data record in every CSV and JSONL file; all docs read separately. No sampling. Key duplicates are raw exact keys, not entity matches. Nested null-parent absence is not counted as a leaf null. Date extrema use ISO date prefixes, not a complete timezone parser.', 'file_count':len(files),'table_count':len(tables),'total_bytes':sum(f['bytes'] for f in files),'total_source_records':sum(f['rows'] for f in files),'valid_source_records':sum(f['valid_rows'] for f in files),'invalid_json_records':sum(f['invalid_json'] for f in files),'tables':tables,'anomalies':dict(anomalies),'ecommerce_nested':dict(nested),'categorical_counts':{k:dict(v) for k,v in status.items()}}
 (OUT/'dataset_profile.json').write_text(json.dumps(summary,indent=2)+'\n')
 (OUT/'file_manifest.json').write_text(json.dumps(files,indent=2)+'\n')
 (OUT/'column_profile.json').write_text(json.dumps(fields,indent=2)+'\n')
 lines=['# Full dataset audit','',summary['scope'],'',f"Data files: **{len(files)}**. Logical tables: **{len(tables)}**. Bytes: **{summary['total_bytes']:,}**. Source records: **{summary['total_source_records']:,}** (CSV excludes headers; JSONL includes malformed lines).",'', '| Table | Files | Source rows | Valid rows | Extra raw key rows |','|---|---:|---:|---:|---:|']
 for name,t in sorted(tables.items()): lines.append(f"| {name} | {t['files']} | {t['rows']:,} | {t['valid_rows']:,} | {t['extra_rows_at_declared_key'] if t['extra_rows_at_declared_key'] is not None else 'event grain; not assessed'} |")
 lines+=['','## Measured anomalies','',f"Malformed JSON lines: **{summary['invalid_json_records']:,}**. Valid raw e-commerce documents contain **{nested['item_rows']:,}** item elements and **{nested['tracking_event_rows']:,}** tracking events. These include resend duplicates.",'','| Check | Records |','|---|---:|']
 for k,v in sorted(anomalies.items()): lines.append(f'| {k} | {v:,} |')
 lines+=['','## Interpretation','', '- Raw key repeats measure candidate duplicate versions. They do not prove which records are duplicates or which version should win.','- The documentation contains approximate design-time rates; use these measured results when they differ.','- Some product columns present in the files, including `supplier_id_primary`, exceed the dictionary.','- E-commerce shipping uses `postal_code`; customer addresses use `postalCode`. Use the observed schema.','- This is descriptive profiling, not a completed business-rule implementation or an entity-resolution answer key.','- Negative amounts are reported without changing source values. No FX rates, timezone crosswalk, stock movements, shipment quantities, or procurement facts were supplied.','- See `column_profile.json` for all observed scalar fields, null markers, numeric extrema and ISO-date-prefix ranges; `file_manifest.json` includes all file checksums.']
 (OUT/'DATASET_ANALYSIS.md').write_text('\n'.join(lines)+'\n')
 print(json.dumps({k:summary[k] for k in ['file_count','table_count','total_bytes','total_source_records','invalid_json_records']},indent=2))
 print(json.dumps({'tables':{k:v['rows'] for k,v in tables.items()},'ecommerce_nested':dict(nested),'anomalies':dict(anomalies)},indent=2))

if __name__=='__main__': audit()
