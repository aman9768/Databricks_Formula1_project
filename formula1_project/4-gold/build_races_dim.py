# Databricks notebook source
from pyspark.sql import functions as F

# COMMAND ----------

# MAGIC %run ../0-configuration/environment_configuration

# COMMAND ----------

target_table=f"{catalog_name}.{gold_schema}.dim_races"

# COMMAND ----------

circuits_df=spark.table(f"{catalog_name}.{silver_schema}.circuits")
races_df=spark.table(f"{catalog_name}.{silver_schema}.races")

# COMMAND ----------

dim_races_df=(
    races_df.join(circuits_df,races_df.circuit_id==circuits_df.circuit_id,"inner")                                                                  
)

# COMMAND ----------

dim_races_df=dim_races_df.select(
    races_df.season,
    races_df.round,
    races_df.race_name,
    races_df.race_date,
    circuits_df.circuit_name,
    circuits_df.locality,
    circuits_df.country
)

# COMMAND ----------

(
    dim_races_df
    .write
    .format("delta")
    .mode("overwrite")
    .saveAsTable(target_table)

)