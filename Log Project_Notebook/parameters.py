# Databricks notebook source
datasets = [
    {
        "table_name" : "posts"
    },
    {
        "table_name" : "comments"
    }    
]

# COMMAND ----------

dbutils.jobs.taskValues.set("output_datasets" , datasets)