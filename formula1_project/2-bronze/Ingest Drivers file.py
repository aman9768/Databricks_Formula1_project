# Databricks notebook source
from pyspark.sql import functions as F

# COMMAND ----------

# MAGIC %run ../0-configuration/environment_configuration

# COMMAND ----------

source_file=f"{landing_folder_path}/drivers.json"
table_name=f"{catalog_name}.{bronze_schema}.drivers"

# COMMAND ----------

from pyspark.sql.types import StructType,StructField,IntegerType,StringType,IntegerType,DateType

name_schema=StructType([
    StructField('givenName',StringType()),
    StructField('familyName',StringType()),
   
])

drivers_schema=StructType([
    StructField('driverId',StringType()),
    StructField('name',name_schema),
    StructField('dateOfBirth',DateType()),
    StructField('nationality',StringType()),
    StructField('url',StringType())
])

# COMMAND ----------

drivers_df=(
    spark.read
    .format('json')
    .schema(drivers_schema)
    .option("mode","FAILFAST")
    .load(source_file)

)

# COMMAND ----------

display(drivers_df)

# COMMAND ----------

drivers_final_df=(
  drivers_df
  .withColumn("ingestion_timestamp",F.current_timestamp())
  .withColumn("source_files",F.col('_metadata.file_path'))
    
)


# COMMAND ----------

display(drivers_final_df)

# COMMAND ----------

(
    drivers_final_df
    .write
    .format("delta")
    .mode("overwrite")
    .saveAsTable(table_name)
)