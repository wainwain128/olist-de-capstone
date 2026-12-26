# Olist Star Schema with Simple TaskFlow API

Build an Airflow DAG using a Full Refresh Load to load **4 dimensions** and **1 fact table**. The four dimensions should run in parallel, and the fact table should begin loading only after all dimension tasks have completed successfully.

## What tasks will be included:

- Extract Raw Data
- Transform into Staging
- Load to dw
- Writing tasks with the TaskFlow API (`@dag` and `@task`)
- Running dimension load tasks in parallel
- Running Fact tasks after finishing all dimensions successed.

## Task flow

```mermaid
flowchart LR
    E["extract"] --> T["transform"]
    T --> D1["load_dim_customer"]
    T --> D2["load_dim_product"]
    T --> D3["load_dim_seller"]
    T --> D4["load_dim_date"]
    D1 & D2 & D3 & D4 --> F1["load_fact_order_items"]
```

| Task | Layer | What task will perform |
|---|---|---|
| 1. `extract` | raw | Reads the `raw` tables and copies them to `staging`, unchanged |
| 2. `transform` | staging | Cleans the data and prepares the dimensions and facts |
| 3. `load_dim_*` | dw | Loads the 4 dimensions, **in parallel** |
| 4. `fact_order_items` | dw | Loads fact_order_items, after all dimensions finish |


## Fact tables

| Fact table | One row is | Unique key |
|---|---|---|
| `dw.fact_order_items` | One item in one order | `order_id`, `order_item_id` |

## Dimension tables

| Dimension table | One row is | Unique key |
|---|---|---|
| `dw.dim_customer` | One unique customer | `customer_key`|
| `dw.dim_seller` | One unique seller | `seller_key`|
| `dw.dim_product` | One unique seller | `product_key`|
| `dw.dim_date` | One unique seller | `date_key`|
