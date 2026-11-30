# Lab 12 report: data pipeline automation

## What I did

I ran the retail CSV pipeline manually and with the Airflow `retail_pipeline` DAG. I added four dbt marts: monthly sales by region, the top five products in each category, month-over-month revenue growth, and customers ranked by total spending. I also added a category validation test and an Airflow task that exports monthly product revenue to `data/export/monthly_revenue.csv`.

The starter project specified unavailable DuckDB 2.0.0 and Airflow 3.4.0 releases. I updated the setup to DuckDB 1.5.1 and Airflow 3.3.2 before running it.

## Part B: manual pipeline and questions

The original CSVs loaded 20 customers, 10 products, and 244 sales rows. The dbt run built all 12 models. The 19 dbt tests returned 18 passes, one warning, and no errors.

1. In `stg_sales.sql`, `try_cast(trim(order_date) as date)` converts a date or returns null for an invalid date. `coalesce(try_cast(trim(quantity) as integer), 0)` replaces a missing or invalid quantity with zero. `row_number() over (partition by order_id ...) = 1` keeps one row per order ID. `where quantity >= 0` removes negative quantities.
2. Of the 244 raw sales rows, one duplicate order `1011` and one negative-quantity order `1241` are removed in staging, leaving 242 rows. Order `1242` has an unreadable date and is excluded from `fact_sales`, leaving 241 rows.
3. `not_null_stg_sales_order_date` warns because order `1242` has a null parsed date. Its configuration sets `severity: warn`, so it reports the problem without failing the pipeline.
4. dbt reads `{{ ref('stg_sales') }}` in `fact_sales.sql` as a dependency, so it builds `stg_sales` before `fact_sales`.

## Parts C and D: automated runs

The DAG uses `@daily`, one retry after 20 seconds by default, and `>>` to set task order. The successful baseline run executed all six tasks and exported 53 rows. `extract_load` returns the source row counts as an Airflow XCom.

After `make new-day`, the DAG picked up the July file without a code change. July 2024 revenue was 81,300,000, and the export grew to 62 rows. After `make break`, order `1289` referenced nonexistent customer `999`. `dbt_test` failed its `relationships_fact_sales_customer_id` check. The `report` and `export_monthly_revenue` tasks did not run, so they did not publish a new result from the failed run.

The failed test ran **after** `dbt_run`, so the bad row had already been written to `dw.fact_sales`. To reject it earlier, I would add a customer relationship test on staging sales and use `dbt build` so that upstream tests run before downstream fact models. After `make fix` removed the bad file, the DAG succeeded again and the bad row disappeared from the rebuilt fact table.

## Homework results and lessons learned

The new marts use dbt `ref()` dependencies, joins to dimensions, `ROW_NUMBER()` for product rankings, and `LAG()` for revenue growth. The added `accepted_values` test passed for all product categories. The final DAG run succeeded with the July file included, and `data/export/monthly_revenue.csv` contains 62 data rows.

I learned that Airflow controls when tasks run and whether later tasks should run after a failure, while dbt defines transformations and data checks. A test placed after all transformations can stop a report, but it cannot prevent bad data from entering a table that was already built.
