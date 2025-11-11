# Databricks notebook source
import dlt
from pyspark.sql import functions as F

SOURCE_PATH = "/Volumes/workspace/materialmasterpipeline/material_master_data"  

@dlt.table(
    name="bronze_material_master",
    comment="Bronze layer: raw pipe-delimited material master files with metadata.",
    table_properties={"quality": "bronze"}
)
def bronze_material_master():
    df = (
        spark.read
            .option("header", True)
            .option("sep", "|")                    
            .csv(SOURCE_PATH)
            .withColumn("ingest_time", F.current_timestamp())
    )
    return df.withColumn("source_file", F.col("_metadata.file_path"))

# COMMAND ----------

import dlt
from pyspark.sql import functions as F

@dlt.view
def material_master_cleaned():
    df = dlt.read("bronze_material_master")

    cleaned = (
        df.withColumn("unit_cost", F.regexp_replace("unit_cost", r"[^\d\.\-]", "").cast("double"))
          .withColumn("last_updated", F.to_date("last_updated", "yyyy-MM-dd"))
          .withColumn("lead_time_days", F.col("lead_time_days").cast("int"))
          .withColumn("safety_stock", F.col("safety_stock").cast("int"))
          .withColumn("reorder_level", F.col("reorder_level").cast("int"))
          .withColumn("status",
              F.when(F.lower("status").isin("active", "obsolete", "blocked", "inactive"), F.col("status"))
               .otherwise(F.lit("Active")))
          .withColumn("plant", F.upper("plant"))
          .withColumn("country", F.initcap("country"))
          .withColumn("material_name", F.initcap("material_name"))
    )
    return cleaned

@dlt.expect_or_drop("valid_material_id", "material_id RLIKE '^M[0-9]{5}$'")

@dlt.expect_all_or_drop({
    "non_negative_numbers": "unit_cost >= 0 AND lead_time_days >= 0 AND safety_stock >= 0 AND reorder_level >= 0",
    "valid_date": "last_updated IS NOT NULL"
})

@dlt.table(
    name="silver_material_master",
    comment="Silver layer: standardized and validated material master data with expectations applied.",
    table_properties={"quality": "silver"}
)
def silver_material_master():
    return (
        dlt.read("material_master_cleaned")
           .dropDuplicates(["material_id", "last_updated"])
    )

