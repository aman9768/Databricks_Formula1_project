# Databricks notebook source
from pyspark.sql import functions as F

# COMMAND ----------

# MAGIC %run ../0-configuration/environment_configuration

# COMMAND ----------

bronze_table=f"{catalog_name}.{bronze_schema}.circuits"
silver_table=f"{catalog_name}.{silver_schema}.circuits"

# COMMAND ----------

circuits_df=spark.read.table(bronze_table)

# COMMAND ----------

display(circuits_df)

# COMMAND ----------

circuit_selected_df=circuits_df.select(
    F.col("circuitId"),
    F.col("circuitName"),
    F.col("lat"),
    F.col("long"),
    F.col("locality"),
    F.col("country"),
    F.col("ingestion_timestamp"),
    F.col("source_files")
)

# COMMAND ----------

circuit_renamed_df=(
    circuit_selected_df
    .withColumnRenamed("circuitId","circuit_id")
    .withColumnRenamed("circuitName","circuit_name")
    .withColumnRenamed("lat","latitude")
    .withColumnRenamed("long","longitude")
)



# COMMAND ----------

circuits_valid_df=circuit_renamed_df.filter(
    F.col("circuit_id").isNotNull()
)

display(circuits_valid_df)

# COMMAND ----------

circuits_distinct_df=circuits_valid_df.distinct()

display(circuits_distinct_df)

# COMMAND ----------

circuits_final_df=(circuits_distinct_df
    .withColumn("circuit_name",F.initcap(F.col("circuit_name")))
    .withColumn("locality",F.initcap(F.col("locality")))
)
display(circuits_final_df)

# COMMAND ----------

(
    circuits_final_df
        .write
        .format("delta")
        .mode("overwrite")
        .saveAsTable(silver_table)
    
)

# COMMAND ----------

display(spark.table(silver_table))