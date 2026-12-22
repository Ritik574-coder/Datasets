"""Build a small, repeatable practice extract; never modify original CSVs."""
from __future__ import annotations

import csv
import json
from pathlib import Path

BASE = Path(__file__).resolve().parents[1]
SOURCE = BASE.parent / 'retail_olap_dirty_dataset' / 'data'


def rows(relative):
    with (SOURCE / relative).open(encoding='utf-8', newline='') as handle:
        yield from csv.DictReader(handle)


def related(relative, key, wanted, extras=20):
    selected, other, seen = [], [], set()
    for row in rows(relative):
        value = row[key].strip()
        if value in seen:
            continue
        seen.add(value)
        if value in wanted:
            selected.append(row)
        elif len(other) < extras:
            other.append(row)
    return selected + other


def main():
    sales = []
    for row in rows('source_a_pos/pos_sales_2025.csv'):
        sales.append(row)
        if len(sales) == 500:
            break
    product_ids = {r['product_code'].strip() for r in sales}
    store_ids = {r['store_code'].strip() for r in sales}
    order_ids = {r['pos_transaction_id'].strip() for r in sales}
    products_raw = list(rows('source_pim_product_master/product_master.csv'))
    # Keep duplicate extracts in raw_products, for the cleaning exercises.
    products_raw = [r for r in products_raw if r['sku'].strip() in product_ids] + products_raw[:30]
    sample = {
        'raw_sales': sales,
        'raw_products': products_raw,
        'raw_stores': related('source_a_pos/store_master.csv', 'store_id', store_ids, 5),
        'raw_customers': related('source_c_crm/crm_customers.csv', 'cust_id', set(), 200),
        'raw_payments': [],
        'raw_reviews': [],
    }
    # Preserve independent payment attempts. Include both matching and unmatched orders.
    extra_payments = []
    for row in rows('source_payment_gateway/payments_2025.csv'):
        if row['order_id'].strip() in order_ids:
            sample['raw_payments'].append(row)
        elif len(extra_payments) < 30:
            extra_payments.append(row)
    sample['raw_payments'] += extra_payments
    extra_reviews = []
    for row in rows('source_g_reviews/reviews_2025.csv'):
        if row['sku'].strip() in product_ids and len(sample['raw_reviews']) < 200:
            sample['raw_reviews'].append(row)
        elif len(extra_reviews) < 30:
            extra_reviews.append(row)
    sample['raw_reviews'] += extra_reviews
    output = BASE / 'data' / 'practice_sample.json'
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(json.dumps(sample, ensure_ascii=False, indent=2) + '\n', encoding='utf-8')
    print({name: len(records) for name, records in sample.items()})


if __name__ == '__main__':
    main()
