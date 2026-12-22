# Practice data guide

The original dataset describes a fictional retailer. This workbook bundle includes
a small extract in `data/practice_sample.json`; no download, account or database is
needed after installing Spark. Source CSV files remain unchanged.

## Sample selection

- `raw_sales`: the first **500 physical rows** of `pos_sales_2025.csv`, in file order.
- `raw_products`: every product extract whose trimmed SKU occurs in those sales,
  followed by the first 30 physical product extracts. Duplicates are deliberately
  preserved, including overlap with those extra 30 rows.
- `raw_stores`: the first extract per trimmed store ID that matches a sampled sale,
  plus five unmatched store IDs. Rows remain raw strings.
- `raw_customers`: the first 200 distinct raw CRM customer IDs. They are independent
  of the POS customers; no CRM-to-POS identity mapping is supplied.
- `raw_payments`: all 2025 payment attempts whose exact order ID is in sampled sales,
  plus the first 30 attempts for other orders. Different attempts are preserved.
- `raw_reviews`: the first 200 2025 reviews with a product ID present in sampled
  sales, plus the first 30 rows not selected into that group. The second group may
  include additional matching products once the 200-row cap has been reached.

This is a deterministic learning extract, not random or representative sampling.
Missing joins mean **absent from this sample**, not absent from the whole company.
Repeated raw extract rows are not automatically duplicate business events.
The source file year does not guarantee a valid business date; inspect parsed dates.

## Raw and typed views

Raw CSV values stay strings, including empty strings and literal null markers.
`_sample_row` is a generated one-based sample position, not a business identifier.
Typed columns use safe parsing: invalid text becomes SQL NULL, while the raw view
retains the original. Currency, status and payment-method fields in sales/payments
are trimmed and uppercased. Only INR, USD, GBP, CAD and AED currency codes are kept;
other or blank currency text becomes SQL NULL. Blank sales customer/promotion IDs
become SQL NULL. Missing payment currencies remain unknown; the loader never guesses currency.
Literal null markers in other text fields remain text until an exercise cleans them.

`products` keeps the **first sampled extract per trimmed SKU**. `stores` uses the
first source extract per trimmed store ID. These choices make practice joins unique;
they are not a canonical, latest-record or historical dimension strategy. Product
names, category labels and store country/city labels are not otherwise normalized.
Every exercise is a query over this extract, rather than a complete sales pipeline.

| View | Columns |
|---|---|
| `sales` | `sale_row` INT, `sale_id`, `order_id`, `line_number` INT, `store_id`, `product_id`, `customer_id`, `quantity` INT, `unit_price` DECIMAL(18,2), `discount_pct` DECIMAL(8,2), `net_amount` DECIMAL(18,2), `currency`, `payment_method`, `promo_code`, `order_status`, `sale_date` DATE |
| `products` | `product_id`, `product_name`, `brand`, `department`, `category`, `color`, `size`, `cost_usd` DECIMAL(18,2), `price_usd` DECIMAL(18,2), `product_status`, `launch_date` DATE |
| `stores` | `store_id`, `store_name`, `country`, `city`, `store_type`, `store_status`, `opening_date` DATE |
| `customers` | `customer_id`, `full_name`, `country`, `city`, `email`, `phone`, `segment`, `customer_status`, `registration_date` DATE |
| `payments` | `payment_row` INT, `payment_id`, `order_id`, `amount` DECIMAL(18,2), `currency`, `payment_method`, `payment_status`, `payment_date` DATE |
| `reviews` | `review_row` INT, `review_id`, `product_id`, `user_id`, `rating` INT, `review_text`, `verified_purchase`, `sentiment_label`, `helpful_votes` INT, `review_date` DATE |
| `daily_sales` | `store_id`, `currency`, `sale_date` DATE, `daily_amount` DECIMAL, `line_count` BIGINT |
| `monthly_sales` | `store_id`, `currency`, `month_start` TIMESTAMP, `monthly_amount` DECIMAL, `line_count` BIGINT |

Unmarked columns are STRING. `sale_row`, `payment_row` and `review_row` uniquely
identify sample rows. Source record IDs are not assumed globally unique.
`daily_sales` and `monthly_sales` include only known amount, date and currency rows.
They contain observed dates/months only; missing periods are not filled with zero.
Monetary totals are observed source amounts, not audited revenue. Keep currencies
separate; product prices and costs are USD. No exchange-rate table is provided.
Payment amounts are not reconciled to sales, and retry attempts are not collapsed.

## Small window-function fixture

All 50 window questions use **`window_sales`**, an explicitly synthetic 16-row fixture.
Its columns are `order_id`, `store_id`, `customer_id`, `product_id`, `sale_date` DATE,
`amount` INT, `quantity` INT and `currency` STRING. Every amount is in INR, every order
has one line, and `order_id` is unique. This fixture does not claim to be source data.

| Order | Store | Customer | Product | Date | Amount INR | Quantity |
|---|---|---|---|---|---:|---:|
| W01 | S1 | C1 | P1 | 2025-01-01 | 100 | 1 |
| W02 | S1 | C2 | P2 | 2025-01-01 | 100 | 2 |
| W03 | S1 | C1 | P1 | 2025-01-02 | 200 | 2 |
| W04 | S1 | C3 | P3 | 2025-01-04 | 50 | 1 |
| W05 | S1 | C2 | P1 | 2025-01-05 | 300 | 3 |
| W06 | S1 | C1 | P2 | 2025-02-01 | 0 | 1 |
| W07 | S2 | C2 | P1 | 2025-01-01 | 80 | 1 |
| W08 | S2 | C4 | P2 | 2025-01-02 | 120 | 2 |
| W09 | S2 | C2 | P3 | 2025-01-03 | 120 | 1 |
| W10 | S2 | C4 | P1 | 2025-01-06 | 240 | 3 |
| W11 | S2 | C5 | P2 | 2025-02-01 | 160 | 2 |
| W12 | S2 | C2 | P3 | 2025-02-03 | NULL | 1 |
| W13 | S3 | C5 | P1 | 2025-01-02 | 60 | 1 |
| W14 | S3 | C6 | P2 | 2025-01-03 | 90 | 1 |
| W15 | S3 | C5 | P1 | 2025-02-01 | 90 | 2 |
| W16 | S3 | C6 | P3 | 2025-02-02 | 180 | 2 |

Useful manual checks: there are 6, 6 and 4 orders in S1, S2 and S3. Known amount
totals are **750, 720 and 420 INR** respectively. S2 has five known amounts.
These small checks help you detect mistakes without reading a reference answer.

## Window rules to remember

- A partition divides rows into independent groups; it does not aggregate them away.
- The ORDER BY inside OVER determines the calculation order. Add an outer ORDER BY
  when you need a particular display order.
- Use a stable tie-breaker such as order_id for chronological ROW_NUMBER, LAG and
  ROWS calculations. For amount-based RANK/DENSE_RANK, order by amount alone to
  preserve amount ties.
- Prefix totals use `ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW` explicitly.
- Full-partition LAST_VALUE uses `ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING`.
- A three-row frame is not three calendar dates. The final exercises compare them.
- SUM and AVG ignore NULL amounts. COUNT(*) includes those rows; COUNT(amount) does not.

Official references: [Spark SQL built-in functions](https://spark.apache.org/docs/4.3.0/sql-ref-functions-builtin.html)
and [window-function syntax](https://spark.apache.org/docs/4.3.0/sql-ref-syntax-qry-select-window.html).
