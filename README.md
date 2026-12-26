# Olist Star Schema with Simple TaskFlow API

Build an Airflow DAG that loads **4 dimensions** and **3 fact tables**, with the dimensions running in parallel and then the facts running in parallel.

Use `simple_etl_dag.py` from class as your starting point. It already loads the 4 dimensions and `fact_order_items`. Your new work is to add **`fact_payment`** and **`fact_review`**.

## What you will practise

- Writing tasks with the TaskFlow API (`@dag` and `@task`)
- Running dimension load tasks in parallel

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
| 4. `load_fact_*` | dw | Loads the 1 facts, after all dimensions finish |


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
