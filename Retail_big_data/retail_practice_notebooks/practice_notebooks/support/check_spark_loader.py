"""Integration verification of ingestion and Spark SQL view registration."""
import json
from pathlib import Path
from pyspark.sql import SparkSession, functions as F
from retail_data import load_spark
OUT = Path(__file__).resolve().parents[1] / 'reports' / 'spark_loader_verification.json'
profile = json.loads((OUT.parent / 'dataset_profile.json').read_text())
spark = (SparkSession.builder.master('local[1]').appName('Retail loader verification')
         .config('spark.driver.memory','512m').config('spark.ui.enabled','false')
         .config('spark.sql.shuffle.partitions','2').getOrCreate())
spark.sparkContext.setLogLevel('ERROR')
results = {'engine':'pyspark','version':spark.version,'tables':{},'checks':{}}
try:
    frames=load_spark(spark)
    for name, expected in profile['tables'].items():
        count=spark.sql(f'SELECT COUNT(*) AS n FROM `{name}`').first().n
        target=expected['valid_rows']
        results['tables'][name]={'observed':count,'expected':target,'passed':count==target}
        print(name,count,'PASS' if count==target else 'FAIL',flush=True)
        OUT.write_text(json.dumps(results,indent=2)+'\n')
    raw=spark.table('ecommerce_orders_raw').count()
    rejected=spark.table('ecommerce_orders_quarantine').count()
    results['checks']['json_balance']={'raw':raw,'valid':results['tables']['ecommerce_orders']['observed'],'rejected':rejected,'passed':raw==profile['tables']['ecommerce_orders']['rows'] and rejected==169 and raw==results['tables']['ecommerce_orders']['observed']+rejected}
    item_count=spark.sql('SELECT SUM(size(order.items)) AS n FROM ecommerce_orders').first().n
    results['checks']['nested_items']={'observed':item_count,'expected':profile['ecommerce_nested']['item_rows'],'passed':item_count==profile['ecommerce_nested']['item_rows']}
    raw_markers=spark.sql("SELECT count(*) AS n FROM pos_sales WHERE customer_id = ''").first().n
    results['checks']['blank_preserved']={'observed_blank_customer_ids':raw_markers,'passed':raw_markers>0}
    results['passed']=all(t['passed'] for t in results['tables'].values()) and all(c['passed'] for c in results['checks'].values())
    OUT.write_text(json.dumps(results,indent=2)+'\n')
    assert results['passed'],results
    print('ALL SPARK LOADER CHECKS PASSED',flush=True)
finally:
    spark.stop()
