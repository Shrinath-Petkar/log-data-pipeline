# Databricks notebook source
dbutils.widgets.text("table_name", "")
table = dbutils.widgets.get("table_name")

# COMMAND ----------

# MAGIC %run "/Workspace/Users/shrinath.petkar@gmail.com/Log Project/log_processing_bronze"

# COMMAND ----------

# MAGIC %run "/Workspace/Users/shrinath.petkar@gmail.com/Log Project/log_processing_silver"

# COMMAND ----------

# MAGIC %md
# MAGIC # Gold Layer

# COMMAND ----------

# MAGIC %md
# MAGIC ### ERROR RATE DAILY

# COMMAND ----------

if table == "posts":

    error_rate_daily = df_enriched.groupBy("ingestion_date").agg(
        (count(when(col("status") == 1, True)) / count("*")).alias("error_rate")
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ### USER ACTIVITY DAILY

# COMMAND ----------

if table == "posts":

    user_activity_daily = df_enriched.groupBy("userId", "ingestion_date").count()

# COMMAND ----------

# MAGIC %md
# MAGIC ### TOP ACTIVE USERS

# COMMAND ----------

if table == "posts":

    top_users = user_activity_daily.orderBy("count", ascending=False).limit(10)

# COMMAND ----------

# MAGIC %md
# MAGIC ### DATA QUALITY REPORT

# COMMAND ----------

data_quality = df_enriched.groupBy().agg(
    (count(when(col("is_valid") == True, True)) / count("*")).alias("valid_ratio")
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### COMMENTS PER POST

# COMMAND ----------

if table == "comments":

    comments_per_post = df_enriched.groupBy("postId", "ingestion_date").count()

# COMMAND ----------

# MAGIC %md
# MAGIC # DYNAMIC WRITING GOLD LAYER

# COMMAND ----------

gold_base_path = "abfss://gold@stlogproject.dfs.core.windows.net/"

# COMMAND ----------

# Posts
if table == "posts":
    error_rate_daily.write.format("delta") \
        .mode("overwrite") \
        .option("overwriteSchema", "true") \
        .partitionBy("ingestion_date") \
        .save(f"{gold_base_path}error_rate/")

    user_activity_daily.write.format("delta") \
        .mode("overwrite") \
        .option("overwriteSchema", "true") \
        .partitionBy("ingestion_date") \
        .save(f"{gold_base_path}user_activity/")

    top_users.write.format("delta") \
        .mode("overwrite") \
        .option("overwriteSchema", "true") \
        .save(f"{gold_base_path}top_users/")

    data_quality.write.format("delta") \
        .mode("overwrite") \
        .option("overwriteSchema", "true") \
        .save(f"{gold_base_path}data_quality_posts/")

elif table == "comments":
    comments_per_post.write.format("delta") \
        .mode("overwrite") \
        .option("overwriteSchema", "true") \
        .partitionBy("ingestion_date") \
        .save(f"{gold_base_path}comments_per_post/")

    data_quality.write.format("delta") \
        .mode("overwrite") \
        .option("overwriteSchema", "true") \
        .save(f"{gold_base_path}data_quality_comments/")

print(f"Gold write complete for: {table}")

# COMMAND ----------

table = dbutils.widgets.get("table_name")
print(f"Table: {table}")
print(f"Gold path: {gold_base_path}")

spark.sql("USE CATALOG `log-cata`")
spark.sql("CREATE SCHEMA IF NOT EXISTS gold_logs")
spark.sql("USE SCHEMA gold_logs")

if table == "posts":
    # Drop first to avoid location overlap errors on rerun
    spark.sql("DROP TABLE IF EXISTS error_rate_daily")
    spark.sql("DROP TABLE IF EXISTS user_activity_daily")
    spark.sql("DROP TABLE IF EXISTS top_users")
    spark.sql("DROP TABLE IF EXISTS data_quality_posts")

    spark.sql(f"CREATE TABLE error_rate_daily USING DELTA LOCATION '{gold_base_path}error_rate/'")
    spark.sql(f"CREATE TABLE user_activity_daily USING DELTA LOCATION '{gold_base_path}user_activity/'")
    spark.sql(f"CREATE TABLE top_users USING DELTA LOCATION '{gold_base_path}top_users/'")
    spark.sql(f"CREATE TABLE data_quality_posts USING DELTA LOCATION '{gold_base_path}data_quality_posts/'")
    print("Posts tables registered")

elif table == "comments":
    spark.sql("DROP TABLE IF EXISTS comments_per_post")
    spark.sql("DROP TABLE IF EXISTS data_quality_comments")

    spark.sql(f"CREATE TABLE comments_per_post USING DELTA LOCATION '{gold_base_path}comments_per_post/'")
    spark.sql(f"CREATE TABLE data_quality_comments USING DELTA LOCATION '{gold_base_path}data_quality_comments/'")
    print("Comments tables registered")

spark.sql("SHOW TABLES IN `log-cata`.gold_logs").display()