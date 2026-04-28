# Databricks notebook source
from pyspark.sql import functions as F

# COMMAND ----------

# MAGIC %run ../0-configuration/environment_configuration

# COMMAND ----------

bronze_table=f"{catalog_name}.{bronze_schema}.sprints"
silver_table=f"{catalog_name}.{silver_schema}.sprints"

# COMMAND ----------

sprints_df=(
    spark.table(bronze_table)
        .select(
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

sprints_valid_df=(
    sprints_df
     .filter(
        F.col("season").isNotNull() &
        F.col("round").isNotNull() &
        F.col("constructor_id").isNotNull()&
        F.col("driver_id").isNotNull()
    )
     .dropDuplicates(["season","round","constructor_id","driver_id"])
)

# COMMAND ----------

display(sprints_df.count()-sprints_valid_df.count())

# COMMAND ----------

sprints_final_df=(
    sprints_valid_df
    .withColumn("race_name",F.initcap(F.col("race_name")))
)

# COMMAND ----------

display(sprints_final_df)

# COMMAND ----------

(
   sprints_final_df
    .write
    .format("delta")
    .mode("overwrite")
    .saveAsTable(silver_table)
)

# COMMAND ----------

display(spark.table(silver_table))