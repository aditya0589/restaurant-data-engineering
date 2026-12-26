# restaurant-data-engineering

![Databricks](https://img.shields.io/badge/Databricks-FF3621?style=for-the-badge&logo=databricks&logoColor=white)
![Apache Spark](https://img.shields.io/badge/Apache%20Spark-E25A1C?style=for-the-badge&logo=apachespark&logoColor=white)
![Amazon Kinesis](https://img.shields.io/badge/Amazon%20Kinesis-FF9900?style=for-the-badge&logo=amazonwebservices&logoColor=white)
![AWS IAM](https://img.shields.io/badge/AWS%20IAM-DD344C?style=for-the-badge&logo=amazonwebservices&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-4169E1?style=for-the-badge&logo=postgresql&logoColor=white)
![Python](https://img.shields.io/badge/Python-3776AB?style=for-the-badge&logo=python&logoColor=white)
![Mosaic AI](https://img.shields.io/badge/Mosaic%20AI-1B3139?style=for-the-badge&logo=databricks&logoColor=FF3621)
[![License](https://img.shields.io/badge/License-View-green?style=for-the-badge)](LICENSE)

A streaming and batch data pipeline for a multi-location restaurant business, built on AWS Kinesis, PostgreSQL, and Databricks. It ingests live order events alongside relational operational data, enforces data quality checks, runs LLM-based sentiment and issue extraction on customer reviews, and builds Gold tables for sales, customer 360, and restaurant review reporting.

## Architecture

![Restaurant Lakehouse Analytics Architecture](diagrams/Restaurant%20Lakehouse%20Analytics%20Architecture.png)

## Data Model

![Restaurant Analytics Star Schema Model](diagrams/Restaurant%20Analytics%20Star%20Schema%20Model.png)

## Dashboards

### Customer Orders

Tracks total orders, registered customers, AOV, total revenue, order trends over time, top 5 selling items, volume by day of week, and revenue by order type and food category.

![Customer Orders Dashboard](dashboards/customer_orders_dashboard.png)

### Restaurant Reviews

Tracks average rating, AI-classified sentiment counts (positive / neutral / negative), sentiment trends over time, star-rating distribution, top-rated cities, and operational issue counts (delivery, portion size, food quality, pricing).

![Restaurant Reviews Dashboard](dashboards/reviews_dashboard.png)

## Tech Stack

| Technology | Usage in this project |
| --- | --- |
| Amazon Kinesis Data Streams | Buffers live JSON order events in `us-east-1` (single provisioned shard). |
| AWS IAM | Scoped producer policy in [`aws-setup/iam_policy.json`](aws-setup/iam_policy.json) restricting write access to the target stream. |
| Python & Boto3 | Generates synthetic order events with `pandas` and sends them to Kinesis via `boto3` (`aws-setup/python_producer/python_local_producer.py`). |
| PostgreSQL (Neon) | Stores reference and historical tables (`restaurants`, `customers`, `menu_items`, `historical_orders`, `reviews`) loaded via `\copy`. |
| Databricks Lakeflow Connect | Syncs PostgreSQL tables and Kinesis landing events into Unity Catalog. |
| Spark Structured Streaming | Reads `workspace.00_landing.kinesis_test` and `workspace.01_bronze.reviews` incrementally and parses nested JSON with explicit `StructType` schemas. |
| Databricks Notebooks | Interactive exploration and prototyping under `exploration/`. |
| Lakeflow Declarative Pipelines | Defines Bronze, Silver, and Gold tables/views (`@dp.table`, `@dp.materialized_view`) with row-level expectations. |
| Spark SQL | Runs the streaming review enrichment table (`transformations/silver/fact_reviews.sql`) with SQL constraints and `get_json_object()`. |
| Databricks Mosaic AI | Uses `ai_query('databricks-gpt-oss-20b', ...)` inside `fact_reviews.sql` to label sentiment and flag delivery, food quality, pricing, and portion size issues. |
| Databricks Dashboards (AI/BI) | Interactive reporting dashboards built on `03_gold` (`customer_360`, `restaurant_reviews`, `sales_summary`); exports in `dashboards/`. |
| Medallion Architecture & Star Schema | Separates data into `00_landing`, `01_bronze`, `02_silver` (facts and dimensions), and `03_gold` (aggregates). |
| Databricks Lakeflow Jobs | Orchestrates the Bronze → Silver → Gold task DAG on serverless compute. |
| Databricks Asset Bundles (DAB) | Configures pipelines, jobs, variables, and `dev`/`prod` targets in [`databricks.yml`](databricks.yml). |

## Databricks Concepts

- **Unity Catalog** three-level naming (`workspace.<schema>.<table>`) across `00_landing`, `01_bronze`, `02_silver`, and `03_gold`.
- **Declarative Pipelines** (`pyspark.pipelines`) mixing streaming tables for ingestion/enrichment and materialized views for Gold aggregations.
- **Data quality expectations** using `@dp.expect_all_or_drop` in Python (`fact_orders.py`, `fact_items.py`) and `CONSTRAINT ... ON VIOLATION DROP ROW` in SQL (`fact_reviews.sql`).
- **In-pipeline LLM inference** via `ai_query()` inside a streaming SQL table to parse free-text reviews into typed columns.
- **Partitioning** on `sales_summary` (`partition_cols=['order_date']`).
- **Job DAG orchestration & DABs** managing pipeline dependencies, serverless execution, and parameterized environments in `databricks.yml`.

## Repository Layout

```text
.
├── aws-setup/
│   ├── amazon-kinesis-data-stream-setup.md
│   ├── configure-iam-permissions.md
│   ├── iam_policy.json
│   └── python_producer/
│       └── python_local_producer.py
├── database-setup/
│   ├── postgreSQL_setup.md
│   └── postgresql_setup.sql
├── dashboards/
│   ├── Customer Orders 2026-12-26 18_08_11 2026-12-26 13_32.pdf
│   ├── customer_orders_dashboard.png
│   ├── reviews 2026-12-26 14_04.pdf
│   └── reviews_dashboard.png
├── diagrams/
│   ├── Restaurant Analytics Star Schema Model.png
│   └── Restaurant Lakehouse Analytics Architecture.png
├── exploration/
│   ├── customers_360.ipynb
│   ├── fact_items.ipynb
│   ├── fact_orders.ipynb
│   ├── kinesis.ipynb
│   ├── restaurant_reviews.ipynb
│   ├── sales_summary.ipynb
│   └── sentiment-analysis_reviews.ipynb
├── transformations/
│   ├── kinesis.py
│   ├── silver/
│   │   ├── fact_items.py
│   │   ├── fact_orders.py
│   │   └── fact_reviews.sql
│   └── gold/
│       ├── customers_360.py
│       ├── restaurant_reviews.py
│       └── sales_summary.py
└── databricks.yml
```

## Setup

1. **AWS Kinesis & IAM** — Create the stream and least-privilege policy using [`aws-setup/amazon-kinesis-data-stream-setup.md`](aws-setup/amazon-kinesis-data-stream-setup.md) and [`aws-setup/configure-iam-permissions.md`](aws-setup/configure-iam-permissions.md).
2. **PostgreSQL** — Create and load the source tables in Neon using [`database-setup/postgresql_setup.sql`](database-setup/postgresql_setup.sql).
3. **Producer** — Configure AWS credentials locally and run `aws-setup/python_producer/python_local_producer.py` to publish sample orders. Credential-bearing scripts should stay gitignored.
4. **Lakeflow Connect** — Configure ingestion into Unity Catalog (`workspace.00_landing.kinesis_test`, `workspace.01_bronze.reviews`, `workspace.02_silver.dim_customers`, `workspace.02_silver.dim_restaurants`).
5. **Deploy & Run** — Validate and deploy the Databricks Asset Bundle:

```bash
databricks bundle validate -t dev
databricks bundle deploy -t dev
databricks bundle run restaurant_end_to_end_workflow -t dev
```

## Roadmap

- Wire Lakeflow Connect ingestion pipeline IDs into `databricks.yml` and enable job failure notifications.
- Add GitHub Actions checks for `databricks bundle validate`.

## License

See [LICENSE](LICENSE).
