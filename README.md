# Log Data Processing System
### End-to-End Azure Data Engineering Pipeline | Medallion Architecture

![Azure](https://img.shields.io/badge/Azure-0078D4?style=for-the-badge&logo=microsoftazure&logoColor=white)
![Databricks](https://img.shields.io/badge/Databricks-FF3621?style=for-the-badge&logo=databricks&logoColor=white)
![Apache Spark](https://img.shields.io/badge/Apache%20Spark-E25A1C?style=for-the-badge&logo=apachespark&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta%20Lake-00ADD8?style=for-the-badge&logo=delta&logoColor=white)
![Power BI](https://img.shields.io/badge/Power%20BI-F2C811?style=for-the-badge&logo=powerbi&logoColor=black)
![Python](https://img.shields.io/badge/Python-3776AB?style=for-the-badge&logo=python&logoColor=white)

---

## Project Overview

A production-grade data engineering pipeline that ingests, processes, and visualizes application log data using **Azure Data Factory**, **Azure Databricks**, and **Delta Lake** following the **Medallion Architecture** (Bronze -> Silver -> Gold).

Raw data is fetched from the **JSONPlaceholder API** (simulating real application logs) and processed through three layers of transformation, resulting in aggregated analytics tables exposed via **Power BI**.

---

## Architecture

```
+------------------------------------------------------------------+
|                         DATA SOURCE                              |
|                   JSONPlaceholder API                            |
|            /posts endpoint    /comments endpoint                 |
+------------------------------+-----------------------------------+
                               |
                               v
+------------------------------------------------------------------+
|                       INGESTION LAYER                            |
|                   Azure Data Factory                             |
|                                                                  |
|   ForEach Activity --> Copy Activity (GET API -> ADLS)           |
|   Dynamic: @item() iterates ['posts', 'comments']                |
|   Output: bronze/@{item()}/@{item()}_@{utcNow()}.json            |
+------------------------------+-----------------------------------+
                               |
                               v
+------------------------------------------------------------------+
|                AZURE DATA LAKE STORAGE GEN2                      |
|                      stlogproject                                |
|                                                                  |
|   +--------------+    +--------------+    +--------------+      |
|   |    BRONZE    |    |    SILVER    |    |     GOLD     |      |
|   |  Raw JSON    |    | Cleaned Delta|    |  Aggregated  |      |
|   |  posts/      |    |  posts/      |    |  error_rate/ |      |
|   |  comments/   |    |  comments/   |    |  top_users/  |      |
|   +--------------+    +--------------+    +--------------+      |
+------------------------------+-----------------------------------+
                               |
                               v
+------------------------------------------------------------------+
|               PROCESSING LAYER (Azure Databricks)               |
|                                                                  |
|   PARALLEL PIPELINE                                              |
|   Bronze_posts    -> Silver_posts    -> Gold_posts               |
|   Bronze_comments -> Silver_comments -> Gold_comments            |
+------------------------------+-----------------------------------+
                               |
                               v
+------------------------------------------------------------------+
|                       UNITY CATALOG                              |
|                   log-cata.gold_logs                             |
|                                                                  |
|   error_rate_daily    user_activity_daily    top_users           |
|   comments_per_post   data_quality_posts     data_quality_cmts   |
+------------------------------+-----------------------------------+
                               |
                               v
+------------------------------------------------------------------+
|                       VISUALIZATION                              |
|                         Power BI                                 |
|                 Log Data Processing Dashboard                    |
+------------------------------------------------------------------+
```

---

## Tech Stack

| Layer | Technology |
|---|---|
| Cloud Platform | Microsoft Azure |
| Data Ingestion | Azure Data Factory |
| Data Storage | Azure Data Lake Storage Gen2 |
| Data Processing | Azure Databricks + PySpark |
| File Format | Delta Lake |
| Secret Management | Azure Key Vault |
| Data Catalog | Unity Catalog |
| Visualization | Power BI Desktop |
| Language | Python (PySpark) |

---

## Project Structure

```
log-data-pipeline/
|
+-- notebooks/
|   +-- log_processing_bronze.py     # Raw data reading + ADLS authentication
|   +-- log_processing_silver.py     # Cleaning + transformation
|   +-- log_processing_gold.py       # Aggregations + catalog registration
|
+-- adf/
|   +-- pl_ingest_logs.json                      # ADF ingestion pipeline
|   +-- log_processing_adf_pipeline.json          # ADF notebook pipeline
|   +-- trigger_databricks_job_pipeline.json      # ADF web activity pipeline
|
+-- docs/
|   +-- architecture.png             # Architecture diagram
|   +-- dashboard.png                # Power BI dashboard screenshot
|
+-- .gitignore
+-- LICENSE
+-- README.md
```

---

## Pipeline Layers

### Bronze Layer — Raw Ingestion
**Notebook:** `log_processing_bronze.py`

- Authenticates to ADLS using Service Principal via Azure Key Vault secrets
- Dynamically reads JSON data using `dbutils.widgets` — single notebook handles multiple tables
- Reads raw files from: `abfss://bronze@stlogproject.dfs.core.windows.net/{table}/`

```python
# Dynamic table reading
dbutils.widgets.text("table_name", "")
table = dbutils.widgets.get("table_name")
path = f"abfss://bronze@stlogproject.dfs.core.windows.net/{table}/"
df = spark.read.json(path)
```

---

### Silver Layer — Cleaning and Transformation
**Notebook:** `log_processing_silver.py`

Runs Bronze via `%run` to inherit the `df` dataframe, then applies:

| Step | Transformation |
|---|---|
| 1 | Dynamic null handling per table schema |
| 2 | Remove duplicates on primary key |
| 3 | Data quality flag (is_valid) |
| 4 | Derived columns (text_length) |
| 5 | Metadata enrichment (ingestion_time, source, status, ingestion_date) |
| 6 | Write to Silver as Delta partitioned by ingestion_date |

```python
# Data quality flag example
if table == "posts":
    df_clean = df_clean.withColumn(
        "is_valid",
        when(length(col("title")) > 0, True).otherwise(False)
    )
```

---

### Gold Layer — Aggregations and Catalog Registration
**Notebook:** `log_processing_gold.py`

Creates business-level aggregated tables:

| Table | Description | Source Table |
|---|---|---|
| `error_rate_daily` | Daily error rate (status=1 / total) | posts |
| `user_activity_daily` | Post count per user per day | posts |
| `top_users` | Top 10 most active users | posts |
| `data_quality_posts` | Valid record ratio | posts |
| `comments_per_post` | Comment count per post per day | comments |
| `data_quality_comments` | Valid record ratio | comments |

All tables are written as Delta format to the Gold container and registered in Unity Catalog (`log-cata.gold_logs`).

---

## ADF Pipelines

### 1. pl_ingest_logs — Data Ingestion
```
ForEach(['posts', 'comments'])
    +-- Copy Activity
            Source : HTTP Dataset (JSONPlaceholder API)
            Sink   : ADLS Dataset (bronze/@{item()}/@{item()}_@{utcNow()}.json)
```

### 2. log_processing_adf_pipeline — Notebook Orchestration
```
Bronze_posts    -> Silver_posts    -> Gold_posts
Bronze_comments -> Silver_comments -> Gold_comments
```
Posts and comments chains run in parallel — no dependency between them.

### 3. trigger_databricks_job_pipeline — Job API Trigger
```
Get_PAT_Token (Key Vault REST API - GET)
    +-- Trigger_Databricks_Job (Databricks Jobs REST API - POST)
```

---

## Security

- Service Principal authentication for ADLS access
- Azure Key Vault stores all secrets (`log-secret`, `databricks-pat-token`)
- Databricks Secret Scope (`logscope`) for notebook-level secret access
- Managed Identity for ADF to Key Vault authentication — no passwords stored in ADF
- Unity Catalog access policies for table-level governance

---

## Power BI Dashboard

Connected via Azure Databricks connector to Unity Catalog tables.

| Visual | Source Table | Metric |
|---|---|---|
| Total Posts KPI | top_users | Count |
| Total Comments KPI | comments_per_post | Sum of count |
| Avg Error Rate KPI | error_rate_daily | Average error_rate |
| Data Quality KPI | data_quality_posts | Average valid_ratio |
| Top Active Users bar chart | top_users | userId vs count |
| Comments Per Post bar chart | comments_per_post | postId vs count |
| Error Rate Trend line chart | error_rate_daily | ingestion_date vs error_rate |
| User Activity table | user_activity_daily | All columns |

---

## Setup and Deployment

### Prerequisites
- Azure Subscription
- Azure Databricks Workspace
- Azure Data Factory instance
- Azure Data Lake Storage Gen2 account
- Azure Key Vault
- Power BI Desktop

### Step 1 — Azure Storage Setup
Create the following containers in ADLS:
```
bronze/
silver/
gold/
metastore/
```

### Step 2 — Key Vault Setup
Add the following secrets:
```
log-secret               --> Service Principal client secret
databricks-pat-token     --> Databricks Personal Access Token
```

### Step 3 — Databricks Setup
1. Create a cluster (`log-cluster`)
2. Create a Secret Scope linked to Key Vault (`logscope`)
3. Upload all notebooks from the `notebooks/` folder to your workspace
4. Create a Job with 6 tasks — Bronze, Silver, Gold for both posts and comments
5. Set task parameters: `table_name = posts` and `table_name = comments`

### Step 4 — ADF Setup
1. Create HTTP Linked Service pointing to JSONPlaceholder API
2. Create ADLS Linked Service pointing to stlogproject
3. Create Databricks Linked Service pointing to log-cluster
4. Import pipelines from the `adf/` folder
5. Configure datasets: `ds_api_logs` (source) and `ds_adls_logs` (sink)

### Step 5 — Run the Pipeline
```bash
# Option 1 — Run ingestion then trigger Databricks Job from ADF
ADF -> pl_ingest_logs -> Debug
ADF -> trigger_databricks_job_pipeline -> Debug

# Option 2 — Run ADF notebook pipeline directly
ADF -> log_processing_adf_pipeline -> Debug

# Option 3 — Run from Databricks directly
Databricks -> Jobs -> log_processing_pipeline -> Run now
```

---

## Key Design Decisions

| Decision | Reason |
|---|---|
| Parallel pipeline | Posts and comments are independent — parallel execution halves total runtime |
| Dynamic notebooks via widgets | Single codebase handles multiple tables — follows DRY principle |
| Delta over Parquet | ACID transactions, schema evolution, time travel, and DML support |
| Partition by ingestion_date | Enables partition pruning for faster date-range queries |
| overwriteSchema = true | Allows safe reruns even when schema changes between runs |
| DROP TABLE then CREATE TABLE | Avoids LOCATION_OVERLAP error when re-registering catalog tables |
| Key Vault for all secrets | Production security standard — no credentials hardcoded anywhere |
| Managed Identity for ADF | Passwordless authentication eliminates credential rotation overhead |

---

## Author

**Shrinath Petkar**
- Email: shrinath.petkar@gmail.com
- LinkedIn: www.linkedin.com/in/shrinath-petkar
- GitHub: https://github.com/Shrinath-Petkar

---

## License

This project is licensed under the MIT License. See [LICENSE](LICENSE) for details.
