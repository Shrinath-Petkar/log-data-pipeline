# Databricks notebook source
from pyspark.sql.functions import *
from pyspark.sql.types import *

# COMMAND ----------

# MAGIC %md
# MAGIC ## dbutils.widgets

# COMMAND ----------

dbutils.widgets.text("table_name", "")
table = dbutils.widgets.get("table_name")

# COMMAND ----------

# MAGIC %md
# MAGIC ## dbutils.secrets

# COMMAND ----------

dbutils.secrets.list(scope = "logscope")

# COMMAND ----------

service_credential = dbutils.secrets.get(scope="logscope",key="log-secret")
print(service_credential)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Service Principal

# COMMAND ----------

service_credential = dbutils.secrets.get(scope="logscope",key="log-secret")
 
spark.conf.set("fs.azure.account.auth.type.stlogproject.dfs.core.windows.net", "OAuth")
spark.conf.set("fs.azure.account.oauth.provider.type.stlogproject.dfs.core.windows.net", "org.apache.hadoop.fs.azurebfs.oauth2.ClientCredsTokenProvider")
spark.conf.set("fs.azure.account.oauth2.client.id.stlogproject.dfs.core.windows.net", "cb9c10d0-d341-450c-b5cf-488af3a61497")
spark.conf.set("fs.azure.account.oauth2.client.secret.stlogproject.dfs.core.windows.net", service_credential)
spark.conf.set("fs.azure.account.oauth2.client.endpoint.stlogproject.dfs.core.windows.net", "https://login.microsoftonline.com/3a712e1e-8e04-4c70-b4f5-e08587264901/oauth2/token")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Access Key

# COMMAND ----------

# NOTE: Access key authentication removed for security.
# Authentication is handled via Service Principal using Azure Key Vault.
# See the Service Principal section above.

# COMMAND ----------

# MAGIC %md
# MAGIC ## **DYNAMIC DATA READING FROM BRONZE**

# COMMAND ----------

path = f"abfss://bronze@stlogproject.dfs.core.windows.net/{table}/"

df = spark.read.json(path)

df.display()