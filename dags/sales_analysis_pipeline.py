"""
Sales Analysis Pipeline DAG

This DAG demonstrates:
1. Parallel data ingestion from two sources (sales and products)
2. Data transformation and merging
3. Loading to PostgreSQL
4. Analysis with visualization
5. Cleanup of intermediate files
"""

from __future__ import annotations
import csv
import os
from datetime import datetime, timedelta
from airflow import DAG
from airflow.sdk import task
from airflow.providers.postgres.hooks.postgres import PostgresHook
from psycopg2 import Error as DatabaseError
import shutil
from faker import Faker
import random

# Configuration
OUTPUT_DIR = "/opt/airflow/data"
ANALYSIS_DIR = "/opt/airflow/analysis_output"
SALES_TABLE = "sales"
PRODUCTS_TABLE = "products"
MERGED_TABLE = "sales_analysis"

default_args = {
    "owner": "data_team",
    "retries": 2,
    "retry_delay": timedelta(minutes=1),
    "email_on_failure": False,
}

with DAG(
    dag_id="sales_analysis_pipeline",
    start_date=datetime(2025, 1, 1),
    schedule="@daily",  # Runs daily at midnight
    catchup=False,
    default_args=default_args,
    description="End-to-end sales analysis pipeline with parallel processing",
    tags=["sales", "analysis", "etl"],
) as dag:

    @task()
    def ingest_sales_data(output_dir: str = OUTPUT_DIR, num_records: int = 500) -> str:
        """
        Task 1a: Ingest sales transaction data
        Generates synthetic sales records
        """
        fake = Faker()
        Faker.seed(42)  
        
        sales_data = []
        product_ids = list(range(1, 51)) 
        
        for i in range(1, num_records + 1):
            sales_data.append({
                "sale_id": i,
                "product_id": random.choice(product_ids),
                "quantity": random.randint(1, 10),
                "sale_date": fake.date_between(start_date="-90d", end_date="today").isoformat(),
                "customer_name": fake.name(),
                "region": random.choice(["North", "South", "East", "West"]),
            })
        
        filepath = os.path.join(output_dir, "sales_raw.csv")
        os.makedirs(output_dir, exist_ok=True)
        
        with open(filepath, "w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=sales_data[0].keys())
            writer.writeheader()
            writer.writerows(sales_data)
        
        print(f"✓ Ingested {len(sales_data)} sales records to {filepath}")
        return filepath

    @task()
    def ingest_products_data(output_dir: str = OUTPUT_DIR, num_products: int = 50) -> str:
        """
        Task 1b: Ingest product catalog data
        Generates synthetic product information
        """
        fake = Faker()
        Faker.seed(100)
        
        categories = ["Electronics", "Clothing", "Food", "Books", "Home"]
        products_data = []
        
        for i in range(1, num_products + 1):
            products_data.append({
                "product_id": i,
                "product_name": fake.word().capitalize() + " " + fake.word().capitalize(),
                "category": random.choice(categories),
                "unit_price": round(random.uniform(10.0, 500.0), 2),
                "supplier": fake.company(),
            })
        
        filepath = os.path.join(output_dir, "products_raw.csv")
        os.makedirs(output_dir, exist_ok=True)
        
        with open(filepath, "w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=products_data[0].keys())
            writer.writeheader()
            writer.writerows(products_data)
        
        print(f"✓ Ingested {len(products_data)} products to {filepath}")
        return filepath

    @task()
    def transform_sales(sales_path: str, output_dir: str = OUTPUT_DIR) -> str:
        """
        Task 2a: Transform sales data
        Adds calculated fields and filters invalid records
        """
        transformed_data = []
        
        with open(sales_path, newline="", encoding="utf-8") as f:
            reader = csv.DictReader(f)
            for row in reader:
                # Filter out invalid records (quantity <= 0)
                if row.get("quantity") and row["quantity"].strip():
                    try:
                        if int(row["quantity"]) > 0:
                            transformed_data.append(row)
                    except (ValueError, TypeError):
                        # Skip rows with invalid quantity
                        print(f"Skipping sale with invalid quantity: {row.get('sale_id', 'Unknown')}")
                        continue
        
        output_path = os.path.join(output_dir, "sales_transformed.csv")
        
        with open(output_path, "w", newline="", encoding="utf-8") as f:
            if transformed_data:
                writer = csv.DictWriter(f, fieldnames=transformed_data[0].keys())
                writer.writeheader()
                writer.writerows(transformed_data)
        
        print(f"✓ Transformed {len(transformed_data)} sales records to {output_path}")
        return output_path

    @task()
    def transform_products(products_path: str, output_dir: str = OUTPUT_DIR) -> str:
        """
        Task 2b: Transform products data
        Validates and enriches product information
        """
        transformed_data = []
        
        with open(products_path, newline="", encoding="utf-8") as f:
            reader = csv.DictReader(f)
            for row in reader:
                if row.get("unit_price") and row["unit_price"].strip():
                    try:
                        price = float(row["unit_price"])
                        if price > 0:
                            # Add price tier
                            if price < 50:
                                row["price_tier"] = "Budget"
                            elif price < 200:
                                row["price_tier"] = "Mid-range"
                            else:
                                row["price_tier"] = "Premium"
                            
                            transformed_data.append(row)
                    except (ValueError, TypeError):
                        print(f"Skipping product with invalid price: {row.get('product_name', 'Unknown')}")
                        continue
        
        output_path = os.path.join(output_dir, "products_transformed.csv")
        
        with open(output_path, "w", newline="", encoding="utf-8") as f:
            if transformed_data:
                writer = csv.DictWriter(f, fieldnames=transformed_data[0].keys())
                writer.writeheader()
                writer.writerows(transformed_data)
        
        print(f"✓ Transformed {len(transformed_data)} products to {output_path}")
        return output_path

    @task()
    def merge_datasets(sales_path: str, products_path: str, output_dir: str = OUTPUT_DIR) -> str:
        """
        Task 3: Merge sales and products data
        Performs inner join on product_id and calculates total revenue
        """
        sales_dict = {}
        with open(sales_path, newline="", encoding="utf-8") as f:
            reader = csv.DictReader(f)
            for row in reader:
                sale_id = row["sale_id"]
                sales_dict[sale_id] = row
        
        products_dict = {}
        with open(products_path, newline="", encoding="utf-8") as f:
            reader = csv.DictReader(f)
            for row in reader:
                product_id = row["product_id"]
                products_dict[product_id] = row
        
        # Merge data
        merged_data = []
        for sale_id, sale in sales_dict.items():
            product_id = sale["product_id"]
            if product_id in products_dict:
                product = products_dict[product_id]
                
                quantity = int(sale["quantity"])
                unit_price = float(product["unit_price"])
                total_revenue = round(quantity * unit_price, 2)
                
                merged_row = {
                    "sale_id": sale["sale_id"],
                    "product_id": product_id,
                    "product_name": product["product_name"],
                    "category": product["category"],
                    "quantity": sale["quantity"],
                    "unit_price": product["unit_price"],
                    "total_revenue": total_revenue,
                    "sale_date": sale["sale_date"],
                    "customer_name": sale["customer_name"],
                    "region": sale["region"],
                    "price_tier": product["price_tier"],
                }
                merged_data.append(merged_row)
        
        output_path = os.path.join(output_dir, "sales_merged.csv")
        
        with open(output_path, "w", newline="", encoding="utf-8") as f:
            if merged_data:
                writer = csv.DictWriter(f, fieldnames=merged_data[0].keys())
                writer.writeheader()
                writer.writerows(merged_data)
        
        print(f"✓ Merged {len(merged_data)} records to {output_path}")
        return output_path

    @task()
    def load_to_postgres(conn_id: str, csv_path: str, table: str) -> int:
        """
        Task 4: Load merged data to PostgreSQL
        Creates schema and table if not exists, then loads data
        """
        schema = "sales_db"
        
        with open(csv_path, newline="", encoding="utf-8") as f:
            reader = csv.DictReader(f)
            fieldnames = reader.fieldnames
            rows = [tuple(r.get(col, "") or None for col in fieldnames) for r in reader]
        
        if not rows:
            print("No rows to insert")
            return 0
        
        create_schema = f"CREATE SCHEMA IF NOT EXISTS {schema};"
        
        create_table = f"""
        CREATE TABLE IF NOT EXISTS {schema}.{table} (
            sale_id INTEGER PRIMARY KEY,
            product_id INTEGER,
            product_name TEXT,
            category TEXT,
            quantity INTEGER,
            unit_price NUMERIC(10, 2),
            total_revenue NUMERIC(10, 2),
            sale_date DATE,
            customer_name TEXT,
            region TEXT,
            price_tier TEXT
        );
        """
        
        delete_rows = f"DELETE FROM {schema}.{table};"
        
        insert_sql = f"""
        INSERT INTO {schema}.{table} 
        ({', '.join(fieldnames)}) 
        VALUES ({', '.join(['%s' for _ in fieldnames])});
        """
        
        hook = PostgresHook(postgres_conn_id=conn_id)
        conn = hook.get_conn()
        
        try:
            with conn.cursor() as cur:
                cur.execute(create_schema)
                cur.execute(create_table)
                cur.execute(delete_rows)
                cur.executemany(insert_sql, rows)
                conn.commit()
                
                inserted = len(rows)
                print(f"✓ Loaded {inserted} rows into {schema}.{table}")
                return inserted
        except DatabaseError as e:
            print(f"✗ Database error: {e}")
            conn.rollback()
            return 0
        finally:
            conn.close()

    @task()
    def analyze_data(conn_id: str, output_dir: str = ANALYSIS_DIR) -> str:
        """
        Task 5: Perform analysis on the data
        - Calculate summary statistics
        - Create visualizations
        - Generate insights report
        """
        import pandas as pd
        import matplotlib
        matplotlib.use('Agg')  # Use non-GUI backend
        import matplotlib.pyplot as plt
        import seaborn as sns
        
        os.makedirs(output_dir, exist_ok=True)
        
        # Read data from PostgreSQL
        hook = PostgresHook(postgres_conn_id=conn_id)
        query = "SELECT * FROM sales_db.sales_analysis;"
        df = hook.get_pandas_df(query)
        
        print(f"✓ Retrieved {len(df)} records for analysis")
        
        # Analysis 1: Revenue by category
        category_revenue = df.groupby('category')['total_revenue'].sum().sort_values(ascending=False)
        
        plt.figure(figsize=(10, 6))
        category_revenue.plot(kind='bar', color='steelblue')
        plt.title('Total Revenue by Product Category', fontsize=14, fontweight='bold')
        plt.xlabel('Category')
        plt.ylabel('Total Revenue ($)')
        plt.xticks(rotation=45)
        plt.tight_layout()
        chart1_path = os.path.join(output_dir, "revenue_by_category.png")
        plt.savefig(chart1_path, dpi=300, bbox_inches='tight')
        plt.close()
        print(f"✓ Saved chart: {chart1_path}")
        
        # Analysis 2: Revenue by region
        region_revenue = df.groupby('region')['total_revenue'].sum().sort_values(ascending=False)
        
        plt.figure(figsize=(8, 8))
        plt.pie(region_revenue, labels=region_revenue.index, autopct='%1.1f%%', startangle=90)
        plt.title('Revenue Distribution by Region', fontsize=14, fontweight='bold')
        plt.axis('equal')
        chart2_path = os.path.join(output_dir, "revenue_by_region.png")
        plt.savefig(chart2_path, dpi=300, bbox_inches='tight')
        plt.close()
        print(f"✓ Saved chart: {chart2_path}")
        
        # Analysis 3: Sales trend over time
        df['sale_date'] = pd.to_datetime(df['sale_date'])
        daily_revenue = df.groupby('sale_date')['total_revenue'].sum().sort_index()
        
        plt.figure(figsize=(12, 6))
        daily_revenue.plot(color='green', linewidth=2)
        plt.title('Daily Revenue Trend', fontsize=14, fontweight='bold')
        plt.xlabel('Date')
        plt.ylabel('Revenue ($)')
        plt.grid(True, alpha=0.3)
        plt.tight_layout()
        chart3_path = os.path.join(output_dir, "revenue_trend.png")
        plt.savefig(chart3_path, dpi=300, bbox_inches='tight')
        plt.close()
        print(f"✓ Saved chart: {chart3_path}")
        
        # Generate summary report
        report = f"""
SALES ANALYSIS REPORT
Generated: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}
{'='*60}

SUMMARY STATISTICS:
- Total Transactions: {len(df):,}
- Total Revenue: ${df['total_revenue'].sum():,.2f}
- Average Order Value: ${df['total_revenue'].mean():.2f}
- Total Quantity Sold: {df['quantity'].sum():,}

TOP 5 CATEGORIES BY REVENUE:
{category_revenue.head().to_string()}

REGIONAL BREAKDOWN:
{region_revenue.to_string()}

TOP 5 PRODUCTS BY REVENUE:
{df.groupby('product_name')['total_revenue'].sum().nlargest(5).to_string()}

ANALYSIS COMPLETE
Charts saved to: {output_dir}
"""
        
        report_path = os.path.join(output_dir, "analysis_report.txt")
        with open(report_path, "w") as f:
            f.write(report)
        
        print(f"✓ Generated analysis report: {report_path}")
        print(report)
        
        return report_path

    @task()
    def train_simple_model(conn_id: str, output_dir: str = ANALYSIS_DIR) -> str:
        """
        Task 6: Train a simple ML model to predict revenue category
        Uses Random Forest classifier
        """
        import pandas as pd
        from sklearn.model_selection import train_test_split
        from sklearn.ensemble import RandomForestClassifier
        from sklearn.metrics import classification_report, accuracy_score
        import pickle
        
        hook = PostgresHook(postgres_conn_id=conn_id)
        query = "SELECT * FROM sales_db.sales_analysis;"
        df = hook.get_pandas_df(query)
        
        df['revenue_category'] = pd.cut(
            df['total_revenue'], 
            bins=[0, 100, 500, float('inf')],
            labels=['Low', 'Medium', 'High']
        )
        
        # Feature engineering
        df['month'] = pd.to_datetime(df['sale_date']).dt.month
        df['day_of_week'] = pd.to_datetime(df['sale_date']).dt.dayofweek
        
        feature_cols = ['quantity', 'unit_price', 'month', 'day_of_week']
        X = df[feature_cols]
        y = df['revenue_category']
        
        X_train, X_test, y_train, y_test = train_test_split(
            X, y, test_size=0.2, random_state=42
        )
        
        model = RandomForestClassifier(n_estimators=100, random_state=42)
        model.fit(X_train, y_train)
        
        y_pred = model.predict(X_test)
        accuracy = accuracy_score(y_test, y_pred)
        report = classification_report(y_test, y_pred)
        
        # Save model
        model_path = os.path.join(output_dir, "revenue_classifier.pkl")
        with open(model_path, "wb") as f:
            pickle.dump(model, f)
        
        # Save evaluation report
        ml_report = f"""
MACHINE LEARNING MODEL REPORT
{'='*60}

MODEL: Random Forest Classifier
TASK: Revenue Category Prediction

ACCURACY: {accuracy:.2%}

CLASSIFICATION REPORT:
{report}

MODEL FEATURES:
{', '.join(feature_cols)}

Model saved to: {model_path}
"""
        
        ml_report_path = os.path.join(output_dir, "ml_model_report.txt")
        with open(ml_report_path, "w") as f:
            f.write(ml_report)
        
        print(f"✓ Trained ML model with accuracy: {accuracy:.2%}")
        print(ml_report)
        
        return ml_report_path

    @task()
    def cleanup_intermediate_files(folder_path: str = OUTPUT_DIR) -> None:
        """
        Task 7: Clean up intermediate CSV files
        Keeps only essential data
        """
        if not os.path.exists(folder_path):
            print(f"Folder {folder_path} does not exist")
            return
        
        files_to_keep = []  # Keep nothing or specify files to keep
        deleted_count = 0
        
        for filename in os.listdir(folder_path):
            if filename not in files_to_keep:
                file_path = os.path.join(folder_path, filename)
                try:
                    if os.path.isfile(file_path):
                        os.remove(file_path)
                        deleted_count += 1
                        print(f"✓ Deleted: {filename}")
                    elif os.path.isdir(file_path):
                        shutil.rmtree(file_path)
                        deleted_count += 1
                        print(f"✓ Deleted directory: {filename}")
                except Exception as e:
                    print(f"✗ Failed to delete {file_path}: {e}")
        
        print(f"✓ Cleanup complete. Deleted {deleted_count} items from {folder_path}")

    # ========== DAG Task Dependencies ==========
    
    # Parallel ingestion (Tasks 1a and 1b run simultaneously)
    sales_raw = ingest_sales_data()
    products_raw = ingest_products_data()
    
    # Parallel transformation (Tasks 2a and 2b run simultaneously)
    sales_transformed = transform_sales(sales_raw)
    products_transformed = transform_products(products_raw)
    
    # Merge (Task 3 waits for both transformations)
    merged_data = merge_datasets(sales_transformed, products_transformed)
    
    # Load to database (Task 4)
    load_complete = load_to_postgres(
        conn_id="postgres_default",
        csv_path=merged_data,
        table=MERGED_TABLE
    )
    
    analysis_report = analyze_data(conn_id="postgres_default")
    ml_report = train_simple_model(conn_id="postgres_default")
    
    cleanup = cleanup_intermediate_files()
    
    load_complete >> [analysis_report, ml_report] >> cleanup