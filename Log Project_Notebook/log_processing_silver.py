# Databricks notebook source
dbutils.widgets.text("table_name", "")
table = dbutils.widgets.get("table_name")

# COMMAND ----------

# MAGIC %run "/Workspace/Users/shrinath.petkar@gmail.com/Log Project/log_processing_bronze"

# COMMAND ----------

# MAGIC %md
# MAGIC ## **SILVER LAYER TRANSFORMATIONS (DYNAMIC)**

# COMMAND ----------

# MAGIC %md
# MAGIC ### **STEP 1 — DYNAMIC HANDLE NULLS**

# COMMAND ----------

if table == "posts":
    df_clean = df.select(
        col("userId"),
        col("id").alias("post_id"),
        col("title"),
        col("body")
    ).dropna(subset=["post_id", "userId"])

elif table == "comments":
    df_clean = df.select(
        col("postId"),
        col("id").alias("comment_id"),
        col("name"),
        col("email"),
        col("body")
    ).dropna(subset=["comment_id", "postId"])

# COMMAND ----------

# MAGIC %md
# MAGIC ### **STEP 2 — DYNAMIC REMOVE DUPLICATES**

# COMMAND ----------

if table == "posts":
    df_clean = df_clean.dropDuplicates(["post_id"])
else:
    df_clean = df_clean.dropDuplicates(["comment_id"])

# COMMAND ----------

# MAGIC %md
# MAGIC ### **STEP 3 — DYNAMIC DATA QUALITY FLAG**

# COMMAND ----------

if table == "posts":
    df_clean = df_clean.withColumn(
        "is_valid",
        when(length(col("title")) > 0, True).otherwise(False)
    )
else:
    df_clean = df_clean.withColumn(
        "is_valid",
        when(length(col("email")) > 0, True).otherwise(False)
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ### **STEP 4 — DYNAMIC DERIVED COLUMN**

# COMMAND ----------

if table == "posts":
    df_clean = df_clean.withColumn(
        "text_length",
        length(col("title"))
    )
else:
    df_clean = df_clean.withColumn(
        "text_length",
        length(col("body"))
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ### **STEP 5 — ADDING METADATA**

# COMMAND ----------

df_enriched = df_clean \
    .withColumn("ingestion_time", current_timestamp()) \
    .withColumn("source", lit(table)) \
    .withColumn("status", (rand()*10).cast("int") % 2) \
    .withColumn("ingestion_date", to_date(col("ingestion_time")))

# COMMAND ----------

# MAGIC %md
# MAGIC ### **STEP 6 —  DYNAMIC DATA WRITING WITH PARTITIONING**

# COMMAND ----------

silver_path = f"abfss://silver@stlogproject.dfs.core.windows.net/{table}/"

df_enriched.write.format("delta") \
    .mode("overwrite") \
    .partitionBy("ingestion_date") \
    .option("path" , silver_path) \
    .option("overwriteSchema" , True) \
    .save()