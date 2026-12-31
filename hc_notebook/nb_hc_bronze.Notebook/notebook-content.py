# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "8ebcc3f6-00cb-4de7-8ceb-816c200bc4f0",
# META       "default_lakehouse_name": "lh_healthcare",
# META       "default_lakehouse_workspace_id": "df156989-3db0-42ac-b11b-5da6d44c62d6",
# META       "known_lakehouses": [
# META         {
# META           "id": "8ebcc3f6-00cb-4de7-8ceb-816c200bc4f0"
# META         }
# META       ]
# META     }
# META   }
# META }

# MARKDOWN ********************

# BRONZE NOTEBOOK

# CELL ********************

# importing required packages
from pyspark.sql.functions import *
import com.microsoft.spark.fabric
from com.microsoft.spark.fabric.Constants import Constants

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

spark.sql("CREATE SCHEMA IF NOT EXISTS bronze")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Create bronze processing audit table
spark.sql("""
    CREATE TABLE IF NOT EXISTS dbo.bronze_processing_audit(
        source_system STRING,
        ingestion_run_id STRING,
        config_id INT,
        database_name STRING,
        batch_id STRING,
        business_date DATE,
        source_file_path STRING,
        expected_rows BIGINT,
        actual_rows BIGINT,
        processing_status STRING,
        processed_at TIMESTAMP,
        error_message STRING
    )
    USING DELTA
""")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# reading sql ingestion audit table data here
sql_audit_df = spark.read.synapsesql(
    "wh_healthcare.audit_schema.sql_ingestion_audit"
).orderBy(col("config_id"))

display(sql_audit_df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Filter successful ingestion records

successful_sql_df = sql_audit_df.filter(
    (col("status") == "SUCCESS") &
    (col("rows_copied") > 0) &
    (col("rows_read") == col("rows_copied"))
)

display(successful_sql_df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

sql_files_df = successful_sql_df.withColumn("source_system", lit("HMS"))\
                                .withColumnRenamed("pipeline_run_id", "ingestion_run_id")\
                                .withColumnRenamed("source_table", "dataset_name")\
                                .withColumn("source_file_path", concat(col("target_path"), lit("/"), col("dataset_name"), lit(".parquet")))\
                                .withColumn("expected_rows", col("rows_copied"))

display(sql_files_df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

display(
    sql_files_df.groupBy("batch_id", "business_date")
    .agg(
        count("*").alias("total_extracts"),
        sum("expected_rows").alias("total_records")
    )
    .orderBy(col("business_date").asc())
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# identify previously processed extracts

processed_df = spark.table("dbo.bronze_processing_audit")\
                    .filter(col("processing_status") == "SUCCESS")\
                    .select(
                        "source_system",
                        "ingestion_run_id",
                        "config_id"
                    )

display(processed_df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Identify pending Extracts

pending_sql_df = sql_files_df.join(
    processed_df, on = ["source_system", "ingestion_run_id", "config_id"], how = "left_anti"
)\
.orderBy(col("business_date"), col("high_watermark"), col("config_id"))

display(pending_sql_df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Verify pending extract counts
display(
    pending_sql_df.groupBy("business_date")
    .agg(
        count("*").alias("pending_extracts"),
        sum("expected_rows").alias("expected_records")
    )
    .orderBy("business_date")
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Define Primary keys for all 10 healthcare datasets(HMS & RCM)

table_config = {
    "hospitals" : ["hospital_id"],
    "departments" : ["department_id"],
    "providers": ["provider_id"],
    "patients": ["patient_id"],
    "appointments": ["appointment_id"],
    "encounters": ["encounter_id"],
    "prescriptions": ["prescription_id"],
    "lab_results": ["lab_result_id"],
    "insurance_plans": ["plan_id"],
    "claims": ["claim_id"]
}

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Test the configuration

table_name = "patients"
primary_keys = table_config[table_name]
print(primary_keys)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

merge_condition = " AND ".join(
    [f"t.{key} = s.{key}" for key in primary_keys]
)

print(merge_condition)

# t ---> target
# s ----> source

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
