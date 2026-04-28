# Databricks notebook source
from pyspark.sql import functions as F

# COMMAND ----------

# MAGIC %run ../0-configuration/environment_configuration

# COMMAND ----------

bronze_table=f"{catalog_name}.{bronze_schema}.results"
silver_table=f"{catalog_name}.{silver_schema}.results"

# COMMAND ----------

results_df=spark.table(bronze_table)

# COMMAND ----------

results_selected_df = results_df.select(
    "round",
    "season",
    "constructorId",
    "driverId",
    "date",
    "raceName",
    "grid",
    "laps",
    "number",
    "points",
    "position",
    "positionText",
    "status",
    "ingestion_timestamp",
    "source_files"
)

# COMMAND ----------

results_renamed_df=(
    results_selected_df
        .withColumnRenamed("constructorId", "constructor_id")
        .withColumnRenamed("driverId", "driver_id")
        .withColumnRenamed("raceName", "race_name")
        .withColumnRenamed("date", "race_date")
        .withColumnRenamed("grid", "grid_position")
        .withColumnRenamed("laps", "completed_laps")
        .withColumnRenamed("number", "car_number")
        .withColumnRenamed("position", "final_position")
        .withColumnRenamed("positionText", "final_position_text")
)


# COMMAND ----------

results_valid_df=(
    results_renamed_df
    .filter(
        F.col("season").isNotNull() &
        F.col("round").isNotNull() &
        F.col("constructor_id").isNotNull()&
        F.col("driver_id").isNotNull()
    )
)

# COMMAND ----------

display(results_renamed_df.count()-results_valid_df.count())

# COMMAND ----------

results_distinct_df=results_valid_df.dropDuplicates(["season","round","constructor_id","driver_id"])

# COMMAND ----------

results_final_df=(
    results_distinct_df
    .withColumn("race_name",F.initcap(F.col("race_name")))
)

# COMMAND ----------

(
   results_final_df
    .write
    .format("delta")
    .mode("overwrite")
    .saveAsTable(silver_table)
)