# End-to-End E-Commerce Data Engineering Platform

Production-style data engineering pipeline that ingests e-commerce transaction, customer and product data, validates & transforms it, and loads curated data into an analytical warehouse.

## Architecture

```
Raw Data (CSV / JSON) 
    → Kafka (optional streaming) / Local files
    → Airflow DAGs (orchestration)
    → PySpark (batch processing + data quality)
    → PostgreSQL (staging + curated warehouse)
    → Power BI / any BI tool (analytics layer)
```

## Tech Stack
- **Python**, **SQL**, **PostgreSQL**
- **PySpark** (batch processing)
- **Apache Airflow** (orchestration)
- **Apache Kafka** (optional real-time ingestion)
- **AWS S3** (raw & processed storage – mocked locally)
- **Docker** & **Docker Compose**
- **Power BI** (dashboard ready)

## Project Structure
```
ecommerce_data_platform/
├── airflow/
│   └── dags/
│       └── ecommerce_etl_dag.py
├── spark/
│   ├── jobs/
│   │   ├── extract_transform.py
│   │   └── data_quality.py
│   └── conf/
├── sql/
│   ├── schema.sql
│   └── curated_views.sql
├── data/
│   ├── raw/               # sample CSVs
│   └── processed/
├── docker-compose.yml
├── requirements.txt
├── .env.example
└── README.md
```

## Quick Start

### 1. Prerequisites
- Docker & Docker Compose
- Python 3.10+
- Java 11+ (for Spark)

### 2. Setup
```bash
git clone <your-repo-url>
cd ecommerce_data_platform
cp .env.example .env
docker-compose up -d
```

### 3. Initialize Database
```bash
psql -h localhost -U ecommerce -d ecommerce_dw -f sql/schema.sql
```

### 4. Run Spark Jobs Locally
```bash
pip install -r requirements.txt
spark-submit --master local[*] spark/jobs/extract_transform.py
```

### 5. Trigger Airflow DAG
- Open http://localhost:8080 (admin / admin)
- Enable & trigger `ecommerce_daily_etl`

## Data Model (Curated Layer)

| Table              | Description                          |
|--------------------|--------------------------------------|
| dim_customer       | Customer dimension                   |
| dim_product        | Product dimension                    |
| dim_date           | Date dimension                       |
| fact_orders        | Order facts                          |
| fact_order_items   | Order line items                     |

## Sample Metrics You Can Build
- Daily GMV & order volume
- Customer lifetime value (CLV)
- Product performance
- Category-wise sales trends

## Future Enhancements
- Add dbt for transformations
- Great Expectations for data quality
- Real-time streaming with Kafka + Spark Structured Streaming
- CI/CD with GitHub Actions

---
**Author**: Pradyumna Balaji Akkaldevi  
**Role Target**: Data Engineer / Analytics Engineer
