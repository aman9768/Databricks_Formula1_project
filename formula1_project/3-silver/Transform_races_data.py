# Databricks notebook source
from pyspark.sql import functions as F

# COMMAND ----------

# MAGIC %run ../0-configuration/environment_configuration

# COMMAND ----------

bronze_table=f"{catalog_name}.{bronze_schema}.races"
silver_table=f"{catalog_name}.{silver_schema}.races"

# COMMAND ----------

races_df=spark.table(bronze_table)

# COMMAND ----------

races_selected_df=races_df.select(
    F.col("season"),
    F.col("round"),
    F.col("raceName"),
    F.col("date"),
    F.col("circuitId"),
    F.col("ingestion_timestamp"),
    F.col("source_files")
)

# COMMAND ----------

races_renamed_df=(races_selected_df
                  .withColumnRenamed("circuitId","circuit_id")
                  .withColumnRenamed("raceName","race_name")
                  .withColumnRenamed("date","race_date")
)

# COMMAND ----------

races_distinct_df=races_renamed_df.dropDuplicates(["season","round"])

# COMMAND ----------

display(races_distinct_df)

# COMMAND ----------

races_final_df=(
    races_distinct_df.withColumn("race_name",F.initcap(F.col("race_name")))
                     
)

# COMMAND ----------

display(races_final_df)

# COMMAND ----------

(
    races_final_df
    .write
    .format("delta")
    .mode("overwrite")
    .saveAsTable(silver_table)
)