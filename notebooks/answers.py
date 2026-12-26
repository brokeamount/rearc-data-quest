# Databricks notebook source
# MAGIC %md
# MAGIC # Answers
# MAGIC Attach to serverless, set the two widgets to the pipeline's catalog and schema, Run all.

# COMMAND ----------

import sys
from pathlib import Path

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "rearc_data_quest")
spark.sql(f"USE `{dbutils.widgets.get('catalog')}`.`{dbutils.widgets.get('schema')}`")
sys.path.insert(0, str(Path.cwd().parent / "src" / "pipeline"))

from gold_pyspark import all_gold

# COMMAND ----------

# MAGIC %md ## Q1. US population 2013-2018: mean and standard deviation

# COMMAND ----------

display(spark.table("gold_population_stats"))

# COMMAND ----------

# MAGIC %md ## Q2. Best year for every BLS series

# COMMAND ----------

display(spark.table("gold_best_year_by_series").orderBy("series_id"))

# COMMAND ----------

# MAGIC %md ## Q3. PRS30006032, Q01, with population

# COMMAND ----------

display(spark.table("gold_series_population").orderBy("year"))

# COMMAND ----------

# MAGIC %md ## The PySpark alternative returns the same rows as the Spark SQL Gold tables

# COMMAND ----------

for table, alternative in all_gold(spark.table).items():
    primary = spark.table(table)
    differences = primary.exceptAll(alternative).count() + alternative.exceptAll(primary).count()
    print(f"{table}: {primary.count()} rows, {differences} differences")
    assert differences == 0

# COMMAND ----------

# MAGIC %md ## Control tables

# COMMAND ----------

display(spark.table("source_config"))
display(spark.table("ingestion_state").orderBy("source_name", "file_name"))
display(spark.table("pipeline_object_list"))
