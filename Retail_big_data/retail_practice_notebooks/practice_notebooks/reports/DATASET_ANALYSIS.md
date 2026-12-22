# Full dataset audit

Every data record in every CSV and JSONL file; all docs read separately. No sampling. Key duplicates are raw exact keys, not entity matches. Nested null-parent absence is not counted as a leaf null. Date extrema use ISO date prefixes, not a complete timezone parser.

Data files: **77**. Logical tables: **23**. Bytes: **508,044,895**. Source records: **1,778,771** (CSV excludes headers; JSONL includes malformed lines).

| Table | Files | Source rows | Valid rows | Extra raw key rows |
|---|---:|---:|---:|---:|
| bridge_product_supplier | 1 | 27,052 | 27,052 | 0 |
| crm_customer_change_events | 1 | 31,729 | 31,729 | event grain; not assessed |
| crm_customers | 1 | 73,850 | 73,850 | 1050 |
| ecommerce_customers | 1 | 47,600 | 47,600 | 0 |
| ecommerce_orders | 8 | 122,860 | 122,691 | 1691 |
| employee_change_events | 1 | 9,086 | 9,086 | event grain; not assessed |
| employee_master | 1 | 20,252 | 20,252 | 252 |
| inventory_snapshots | 8 | 576,935 | 576,935 | 10287 |
| payments | 9 | 221,454 | 221,454 | 0 |
| pos_loyalty_customers | 1 | 49,000 | 49,000 | 0 |
| pos_sales | 9 | 233,150 | 233,150 | 3989 |
| product_alias_crosswalk | 1 | 317 | 317 | 1 |
| product_category_change_history | 1 | 396 | 396 | event grain; not assessed |
| product_master | 1 | 20,377 | 20,377 | 240 |
| product_name_change_history | 1 | 680 | 680 | event grain; not assessed |
| promotions | 1 | 190 | 190 | 0 |
| returns | 9 | 47,315 | 47,315 | 0 |
| reviews | 9 | 130,771 | 130,771 | 0 |
| shipments | 9 | 164,477 | 164,477 | 0 |
| store_change_events | 1 | 275 | 275 | event grain; not assessed |
| store_master | 1 | 530 | 530 | 10 |
| suppliers_master | 1 | 459 | 459 | 9 |
| warehouse_master | 1 | 16 | 16 | 0 |

## Measured anomalies

Malformed JSON lines: **169**. Valid raw e-commerce documents contain **337,578** item elements and **221,003** tracking events. These include resend duplicates.

| Check | Records |
|---|---:|
| payments_business_date_after_end | 92 |
| payments_business_date_before_launch | 61 |
| pos_sales_business_date_after_end | 208 |
| pos_sales_business_date_before_launch | 124 |
| pos_sales_discount_gt_100 | 691 |
| returns_business_date_before_launch | 12 |
| reviews_business_date_before_launch | 12 |
| reviews_rating_outside_1_to_5 | 1,821 |
| shipments_business_date_after_end | 126 |
| shipments_business_date_before_launch | 36 |

## Interpretation

- Raw key repeats measure candidate duplicate versions. They do not prove which records are duplicates or which version should win.
- The documentation contains approximate design-time rates; use these measured results when they differ.
- Some product columns present in the files, including `supplier_id_primary`, exceed the dictionary.
- E-commerce shipping uses `postal_code`; customer addresses use `postalCode`. Use the observed schema.
- This is descriptive profiling, not a completed business-rule implementation or an entity-resolution answer key.
- Negative amounts are reported without changing source values. No FX rates, timezone crosswalk, stock movements, shipment quantities, or procurement facts were supplied.
- See `column_profile.json` for all observed scalar fields, null markers, numeric extrema and ISO-date-prefix ranges; `file_manifest.json` includes all file checksums.
