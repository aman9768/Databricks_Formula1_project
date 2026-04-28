# Databricks notebook source
from pyspark.sql import functions as F

# COMMAND ----------

# MAGIC %run ../0-configuration/environment_configuration

# COMMAND ----------

source_file=f"{landing_folder_path}/races.csv"
table_name=f"{catalog_name}.{bronze_schema}.races"

# COMMAND ----------

from pyspark.sql.types import StructType,StructField,IntegerType,StringType,IntegerType,DateType

races_schema=StructType([
    StructField('season',IntegerType()),
    StructField('round',IntegerType()),
    StructField('url',StringType()),
    StructField('raceName',StringType()),
    StructField('date',DateType()),
    StructField('circuitId',StringType())
])

# COMMAND ----------

races_df=(
    spark.read
    .format('csv')
    .option('header','true')
    # .option('inferschema','true')
    .option('mode','FAILFAST')
    .schema(races_schema)
    .load(source_file) 
    )

# COMMAND ----------

display(races_df)

# COMMAND ----------

# MAGIC %md
# MAGIC 1. Source File,
# MAGIC 2. Adding ingestion Timestamp

# COMMAND ----------

from pyspark.sql import functions as F
races_final_df=(
  races_df
  .withColumn("ingestion_timestamp",F.current_timestamp())
  .withColumn("source_files",F.col('_metadata.file_path'))
    
)


# COMMAND ----------

display(races_final_df)


# COMMAND ----------

# MAGIC %md
# MAGIC #writing data to bronze table

# COMMAND ----------

(
  races_final_df
    .write
    .format("delta")
    .mode('overwrite')
    .saveAsTable(table_name)
)