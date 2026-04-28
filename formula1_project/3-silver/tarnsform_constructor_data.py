# Databricks notebook source
from pyspark.sql import functions as F

# COMMAND ----------

# MAGIC %run ../0-configuration/environment_configuration

# COMMAND ----------

bronze_table=f"{catalog_name}.{bronze_schema}.constructors"
silver_table=f"{catalog_name}.{silver_schema}.constructors"

# COMMAND ----------

constructors_df=spark.table(bronze_table)

# COMMAND ----------

constructors_dropped_df=constructors_df.drop("url")

# COMMAND ----------

constrcutors_renamed_df=(constructors_dropped_df
                  .withColumnRenamed("constructorId","constructor_id")
                  .withColumnRenamed("name","constructor_name")
                
)

# COMMAND ----------

constructors_final_df=(
    constrcutors_renamed_df.withColumn("nationality",F.initcap(F.col("nationality")))
                     
)

# COMMAND ----------

display(constructors_final_df)

# COMMAND ----------

(
   constructors_final_df
    .write
    .format("delta")
    .mode("overwrite")
    .saveAsTable(silver_table)
)