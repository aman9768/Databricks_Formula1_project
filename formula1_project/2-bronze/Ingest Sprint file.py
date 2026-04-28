# Databricks notebook source
# MAGIC %run ../0-configuration/environment_configuration

# COMMAND ----------

# MAGIC %run ../0-configuration/bornze-helper

# COMMAND ----------

#define source_file and table_name
source_file=f"{landing_folder_path}/sprints"
table_name=f"{catalog_name}.{bronze_schema}.sprints"

# COMMAND ----------

source_file

# COMMAND ----------

from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType, DateType,FloatType

sprints_schema = StructType([
    StructField("date", StringType()),
    StructField("raceName", StringType()),
    StructField("round", IntegerType()),
    StructField("season", IntegerType()),
    StructField("url", StringType()),
    StructField("constructorId", StringType()),
    StructField("driverId", StringType()),
    StructField("grid", IntegerType()),
    StructField("laps", IntegerType()),
    StructField("number", IntegerType()),
    StructField("points", FloatType()),
    StructField("position", IntegerType()),
    StructField("positionText", StringType()),
    StructField("status", StringType())
])

# COMMAND ----------

sprints_df=(
    spark.read
    .format('json')
    .schema(sprints_schema)
    .option('multiline','true')
    .option('mode','FAILFAST')
    .load(source_file)
    )

# COMMAND ----------

display(sprints_df)

# COMMAND ----------

sprints_final_df=add_ingestion_metadata(sprints_df)

# COMMAND ----------

(
    sprints_final_df
    .write
    .format('delta')
    .mode('overwrite')
    .saveAsTable(table_name)
)