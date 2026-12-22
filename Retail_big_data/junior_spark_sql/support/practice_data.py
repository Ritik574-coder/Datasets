"""Bounded retail sample and beginner-friendly Spark SQL temporary views."""
from __future__ import annotations

import json
import os
import sys
from pathlib import Path

BASE = Path(__file__).resolve().parents[1]

VIEW_SQL = {
    'sales': """SELECT _sample_row AS sale_row, source_record_id AS sale_id,
        pos_transaction_id AS order_id, try_cast(line_number AS INT) AS line_number,
        trim(store_code) AS store_id, trim(product_code) AS product_id,
        nullif(trim(customer_id), '') AS customer_id,
        try_cast(quantity AS INT) AS quantity,
        try_cast(unit_price AS DECIMAL(18,2)) AS unit_price,
        try_cast(discount_pct AS DECIMAL(8,2)) AS discount_pct,
        try_cast(net_amount AS DECIMAL(18,2)) AS net_amount,
        CASE WHEN upper(trim(currency)) IN ('INR','USD','GBP','CAD','AED')
             THEN upper(trim(currency)) END AS currency,
        upper(trim(payment_method)) AS payment_method,
        nullif(trim(promo_code), '') AS promo_code,
        upper(trim(order_status)) AS order_status,
        try_cast(substr(trim(transaction_date),1,10) AS DATE) AS sale_date
        FROM raw_sales""",
    'products': """SELECT trim(sku) AS product_id, product_name, brand, department,
        category, color, size, try_cast(unit_cost_usd AS DECIMAL(18,2)) AS cost_usd,
        try_cast(list_price_usd AS DECIMAL(18,2)) AS price_usd,
        upper(trim(product_status)) AS product_status,
        try_cast(launch_date AS DATE) AS launch_date FROM raw_products_unique""",
    'stores': """SELECT trim(store_id) AS store_id, store_name, country, city,
        store_type, store_status, try_cast(opening_date AS DATE) AS opening_date
        FROM raw_stores""",
    'customers': """SELECT cust_id AS customer_id, full_name, country, city,
        email_address AS email, phone_number AS phone, customer_segment AS segment,
        customer_status, try_cast(registration_date AS DATE) AS registration_date
        FROM raw_customers""",
    'payments': """SELECT _sample_row AS payment_row, payment_id, order_id,
        try_cast(amount AS DECIMAL(18,2)) AS amount,
        CASE WHEN upper(trim(currency)) IN ('INR','USD','GBP','CAD','AED')
             THEN upper(trim(currency)) END AS currency,
        upper(trim(payment_method)) AS payment_method,
        upper(trim(payment_status)) AS payment_status,
        try_cast(substr(trim(payment_date),1,10) AS DATE) AS payment_date
        FROM raw_payments""",
    'reviews': """SELECT _sample_row AS review_row, review_id, trim(sku) AS product_id,
        nullif(trim(user_id), '') AS user_id, try_cast(rating AS INT) AS rating,
        review_text, lower(trim(verified_purchase)) AS verified_purchase,
        sentiment_label, try_cast(helpful_votes AS INT) AS helpful_votes,
        try_cast(review_date AS DATE) AS review_date FROM raw_reviews""",
    'daily_sales': """SELECT store_id, currency, sale_date,
        sum(net_amount) AS daily_amount, count(*) AS line_count
        FROM sales WHERE sale_date IS NOT NULL AND currency IS NOT NULL
        AND net_amount IS NOT NULL GROUP BY store_id, currency, sale_date""",
    'monthly_sales': """SELECT store_id, currency, date_trunc('MONTH',sale_date) AS month_start,
        sum(net_amount) AS monthly_amount, count(*) AS line_count
        FROM sales WHERE sale_date IS NOT NULL AND currency IS NOT NULL
        AND net_amount IS NOT NULL GROUP BY store_id, currency, date_trunc('MONTH',sale_date)""",
}

# Explicitly synthetic: small ordered rows, ties, zero values and SQL nulls.
# All amounts are INR. Every order is one line, so order_id is unique here.
WINDOW_ROWS = [
    ('W01','S1','C1','P1','2025-01-01',100,1),
    ('W02','S1','C2','P2','2025-01-01',100,2),
    ('W03','S1','C1','P1','2025-01-02',200,2),
    ('W04','S1','C3','P3','2025-01-04',50,1),
    ('W05','S1','C2','P1','2025-01-05',300,3),
    ('W06','S1','C1','P2','2025-02-01',0,1),
    ('W07','S2','C2','P1','2025-01-01',80,1),
    ('W08','S2','C4','P2','2025-01-02',120,2),
    ('W09','S2','C2','P3','2025-01-03',120,1),
    ('W10','S2','C4','P1','2025-01-06',240,3),
    ('W11','S2','C5','P2','2025-02-01',160,2),
    ('W12','S2','C2','P3','2025-02-03',None,1),
    ('W13','S3','C5','P1','2025-01-02',60,1),
    ('W14','S3','C6','P2','2025-01-03',90,1),
    ('W15','S3','C5','P1','2025-02-01',90,2),
    ('W16','S3','C6','P3','2025-02-02',180,2),
]


def start_spark():
    from pyspark.sql import SparkSession
    os.environ.setdefault('SPARK_LOCAL_IP', '127.0.0.1')
    os.environ.setdefault('PYSPARK_PYTHON', sys.executable)
    spark = (SparkSession.builder.master(os.environ.get('JUNIOR_SPARK_MASTER', 'local[1]'))
             .appName('Junior Spark SQL practice')
             .config('spark.driver.memory', os.environ.get('JUNIOR_SPARK_MEMORY', '512m'))
             .config('spark.sql.shuffle.partitions', '2')
             .config('spark.sql.session.timeZone', 'UTC')
             .config('spark.ui.enabled', 'false').getOrCreate())
    spark.sparkContext.setLogLevel('ERROR')
    return spark


def register_views(spark):
    from pyspark.sql.types import StructType, StructField, StringType, IntegerType
    sample = json.loads((BASE / 'data' / 'practice_sample.json').read_text(encoding='utf-8'))
    seen = set()
    unique_products = []
    for row in sample['raw_products']:
        key = row['sku'].strip()
        if key not in seen:
            seen.add(key)
            unique_products.append(row)
    sample['raw_products_unique'] = unique_products
    for name, records in sample.items():
        if not records:
            raise ValueError(f'Empty required sample: {name}')
        columns = list(records[0])
        schema = StructType([StructField('_sample_row', IntegerType(), False)] +
                            [StructField(c, StringType(), True) for c in columns])
        values = [(i, *(row[c] for c in columns)) for i, row in enumerate(records, 1)]
        spark.createDataFrame(values, schema).createOrReplaceTempView(name)
    for name, query in VIEW_SQL.items():
        spark.sql(query).createOrReplaceTempView(name)
    frame = spark.createDataFrame(WINDOW_ROWS,
        'order_id STRING, store_id STRING, customer_id STRING, product_id STRING, '
        'date_text STRING, amount INT, quantity INT')
    frame.createOrReplaceTempView('_window_seed')
    spark.sql("SELECT order_id, store_id, customer_id, product_id, "
              "cast(date_text AS DATE) AS sale_date, amount, quantity, 'INR' AS currency "
              "FROM _window_seed").createOrReplaceTempView('window_sales')
    spark.catalog.dropTempView('_window_seed')
    return list(VIEW_SQL) + ['window_sales']
