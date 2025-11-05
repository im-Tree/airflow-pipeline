# Sales Analysis Pipeline - Airflow Project

A complete data pipeline using Apache Airflow that ingests, transforms, analyzes sales data, and trains a machine learning model.

---

## Project Overview

This pipeline demonstrates an end-to-end ETL (Extract, Transform, Load) process with:
- **Parallel data ingestion** from two sources
- **Data transformation** and validation
- **PostgreSQL database** integration
- **Data analysis** with visualizations
- **Machine learning** model training
- **Automated cleanup**

---
##  Screenshots

![DAG Success](screenshots/DAG.png)

### Successful DAG Execution

![DAG Success](screenshots/dag_success.png)


---

### DAG Graph View

![DAG Graph](screenshots/dag_graph.png)



----

## 📁 Project Structure

```
airflow-pipeline-project/
├── dags/
│   └── sales_analysis_pipeline.py    # Main DAG (250+ lines)
├── .devcontainer/
│   ├── docker-compose.yml             # 8 Airflow services
│   ├── .Dockerfile                    # Container configuration
│   └── db.env                         # PostgreSQL credentials
├── analysis_output/                   # Generated results
│   ├── revenue_by_category.png        # Bar chart
│   ├── revenue_by_region.png          # Pie chart
│   ├── revenue_trend.png              # Line chart
│   ├── analysis_report.txt            # Summary statistics
│   ├── ml_model_report.txt            # Model performance
│   └── revenue_classifier.pkl         # Trained model
├── requirements.txt                   # Python dependencies
└── README.md                          # This file
```

---

## Pipeline Tasks

| # | Task Name | Description | 
|---|-----------|-------------|
| 1 | `ingest_sales_data` | Generate 500 sales transactions |
| 2 | `ingest_products_data` | Generate 50 product records | 
| 3 | `transform_sales` | Clean and validate sales data | 
| 4 | `transform_products` | Enrich products with price tiers | 
| 5 | `merge_datasets` | Join on product_id, calculate revenue | 
| 6 | `load_to_postgres` | Insert into `sales_db.sales_analysis` | 
| 7 | `analyze_data` | Create 3 visualizations + report | 
| 8 | `train_simple_model` | Train Random Forest classifier | 
| 9 | `cleanup_intermediate_files` | Remove temporary CSV files | 


---

##  Datasets

### 1. Sales Data (500 records)
- **Fields**: sale_id, product_id, quantity, sale_date, customer_name, region
- **Time Range**: Last 90 days
- **Regions**: North, South, East, West

### 2. Products Data (50 records)
- **Fields**: product_id, product_name, category, unit_price, supplier
- **Categories**: Electronics, Clothing, Food, Books, Home
- **Price Range**: $10 - $500

### 3. Merged Dataset (PostgreSQL)
- **Table**: `sales_db.sales_analysis`
- **Records**: ~500 (after merge)
- **Added Fields**: total_revenue, price_tier

---

## Quick Start

### Prerequisites
- Docker Desktop (8GB+ RAM)
- 10GB free disk space

### Setup

```bash
# 1. Clone the repository
git clone https://github.com/im-Tree/airflow-pipeline.git
cd airflow-pipeline

# 2. Start Airflow services
cd .devcontainer
docker compose up -d

# 3. Wait 2 minutes for services to start
docker compose ps

# 4. Access Airflow UI
open http://localhost:8080
# Login: airflow / airflow
```

### Create PostgreSQL Connection

In Airflow UI:
1. Go to **Admin → Connections**
2. Click **+** to add new connection
3. Fill in:
   - **Connection Id**: `postgres_default`
   - **Connection Type**: `Postgres`
   - **Host**: `db`
   - **Schema**: `airflow_db`
   - **Login**: `airflow`
   - **Password**: `airflow`
   - **Port**: `5432`
4. Click **Test** then **Save**

### Run the Pipeline

1. Enable the DAG: Toggle switch to ON
2. Click **Trigger DAG** (▶ button)
3. Wait 3 minutes for completion
4. All tasks should turn green ✅