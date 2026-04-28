# Databricks notebook source
from pyspark.sql import functions as F

# COMMAND ----------

# MAGIC %run ../0-configuration/environment_configuration

# COMMAND ----------

bronze_table=f"{catalog_name}.{bronze_schema}.drivers"
silver_table=f"{catalog_name}.{silver_schema}.drivers"

# COMMAND ----------

drivers_df=spark.table(bronze_table)

# COMMAND ----------

drivers_dropped_df=drivers_df.drop("url")

# COMMAND ----------

drivers_renamed_df=(drivers_dropped_df
                  .withColumnRenamed("driverId","driver_id")
                  .withColumnRenamed("dateOfBirth","date_of_birth")
                
)

# COMMAND ----------

drivers_concat_df=(
    drivers_renamed_df
    .withColumn("driver_name",F.initcap(F.concat_ws(" ",F.col("name.givenName"),F.col("name.familyName"))))
    .drop("name")
)

# COMMAND ----------

display(drivers_concat_df)

# COMMAND ----------

drivers_distinct_df=drivers_concat_df.dropDuplicates(["driver_id"])

# COMMAND ----------

drivers_final_df=(
    drivers_distinct_df.withColumn("nationality",F.initcap(F.col("nationality")))
)

# COMMAND ----------

(
   drivers_final_df
    .write
    .format("delta")
    .mode("overwrite")
    .saveAsTable(silver_table)
)