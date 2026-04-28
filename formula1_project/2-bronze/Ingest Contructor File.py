# Databricks notebook source
from pyspark.sql import functions as F

# COMMAND ----------

# MAGIC %run ../0-configuration/environment_configuration

# COMMAND ----------

# MAGIC %run ../0-configuration/bornze-helper

# COMMAND ----------

#define source_file and table_name
source_file=f"{landing_folder_path}/constructors.json"
table_name=f"{catalog_name}.{bronze_schema}.constructors"

# COMMAND ----------

constructors_schema="""constructorId STRING,
                        name STRING,
                        nationality STRING,
                        url STRING
"""

# COMMAND ----------

# DBTITLE 1,Cell 6
constructor_df=(
    spark.read
        .format("json")
        .option("mode","FAILFAST")
        .schema(constructors_schema)
        .load(source_file)
)

# COMMAND ----------

display(constructor_df)

# COMMAND ----------

constructor_final_df=add_ingestion_metadata(constructor_df)

# COMMAND ----------

# MAGIC %md
# MAGIC #writing data to bronze table

# COMMAND ----------

(
  constructor_final_df
    .write
    .format("delta")
    .mode('overwrite')
    .saveAsTable(table_name)
)