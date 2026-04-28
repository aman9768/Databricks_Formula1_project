# Databricks notebook source
from pyspark.sql import functions as F

# COMMAND ----------

# MAGIC %run ../0-configuration/environment_configuration

# COMMAND ----------

# MAGIC %run ../0-configuration/bornze-helper

# COMMAND ----------

source_file=f"{landing_folder_path}/circuits.csv"
table_name=f"{catalog_name}.{bronze_schema}.circuits"

# COMMAND ----------

from pyspark.sql.types import StructType,StructField,IntegerType,StringType,DoubleType

circuit_schema=StructType([
    StructField('circuitId',StringType()),
    StructField('url',StringType()),
    StructField('circuitName',StringType()),
    StructField('lat',DoubleType()),
    StructField('long',DoubleType()),
    StructField('locality',StringType()),
    StructField('country',StringType()),
])

# COMMAND ----------

cicruit_df=(
    spark.read.format('csv')
    .option('header','true')
    # .option('inferschema','true')
    .option('mode','FAILFAST')
    .schema(circuit_schema)
    .load(source_file) 
    )

# COMMAND ----------

display(cicruit_df)

# COMMAND ----------

# MAGIC %md
# MAGIC 1. Source File,
# MAGIC 2. Adding ingestion Timestamp

# COMMAND ----------

#this can be done by using the function
# circuit_final_df=add_ingestion_metadata(cicruit_df)

# COMMAND ----------

from pyspark.sql import functions as F
circuit_final_df=(
  cicruit_df
  .withColumn("ingestion timestamp",F.current_timestamp())
  .withColumn("source files",F.col('_metadata.file_path'))
    
)


# COMMAND ----------

display(circuit_final_df)


# COMMAND ----------

# MAGIC %md
# MAGIC #writing data to bronze table

# COMMAND ----------

(
  circuit_final_df
    .withColumnRenamed("ingestion timestamp", "ingestion_timestamp")
    .withColumnRenamed("source files", "source_files")
    .write
    .format("delta")
    .mode('overwrite')
    .saveAsTable(table_name)
   
)