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
from pyspark.sql.window import Window
from pyspark.sql.functions import (
    col,
    trim,
    row_number,
    lit,
    current_timestamp
)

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

# MARKDOWN ********************

# <u>**Create Reusable Bronze Data Preparation Function**</u>

# MARKDOWN ********************

# Create a common function to prepare data from all ten datasets before performing Delta MERGE.
# 
# The function will:
# 
# •	Verify required columns.
# 
# •	Standardize updated_at as a timestamp.
# 
# •	Validate that primary keys are not null or blank.
# 
# •	Remove exact duplicate records.
# 
# •	Detect conflicting record versions.
# 
# •	Retain the latest record for each primary key.
# 
# •	Add ingestion metadata.


# CELL ********************

def prepare_bronze_data(df, primary_keys, record):
    # 1. Validate required columns
    required_columns = primary_keys + ["updated_at"]

    for column_name in required_columns:
        if column_name not in df.columns:
            raise ValueError(f"Missing column: {column_name}")
    
    # 2. Covert updated_at into timestamp
    df = df.withColumn("updated_at", col("updated_at").cast("timestamp"))

    # 3. Validate primary keys
    for key in primary_keys:
        invalid_keys = df.filter(col(key).isNull() | (trim(col(key).cast("string")) == ""))

        if invalid_keys.limit(1).count() > 0:
            raise ValueError(
                f"Null or blank primary key: {key}"
            )
    # 4. Validate updated_at
    if df.filter(col("updated_at").isNull()).limit(1).count() > 0:
        raise ValueError("Invalid updated_at timestamp")
    
    # 5. Remove Exact duplicates
    df = df.dropDuplicates()

    # 6. Detect conflicting record versions
    conflicts = df.groupBy(*primary_keys, "updated_at").count().filter(col("count") > 1)

    if conflicts.limit(1).count() > 0:
        raise ValueError(
            "Conflicting records with the same key and timestamp"
        )
    
    # 7. Retain the latest record version
    w = Window.partitionBy(*primary_keys).orderBy(col("updated_at").desc())
    df = df.withColumn("_row_number", row_number().over(w))\
           .filter(col("_row_number") == 1)\
           .drop("_row_number")

    # 8. Add Ingestion metadata
    df = df.withColumn("_batch_id", lit(record["batch_id"]))\
           .withColumn("_run_id", lit(record["ingestion_run_id"]))\
           .withColumn("_source_system", lit(record["source_system"]))\
           .withColumn("_source_file_path", lit(record["source_file_path"]))\
           .withColumn("_business_date", lit(record["business_date"]).cast("date"))\
           .withColumn("_ingestion_time", current_timestamp())

    return df       

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Reusable Delta MERGE Function

from functools import reduce
from delta.tables import DeltaTable

def bronze_upsert(df, table_name, primary_keys):
    target_table = f"bronze.{table_name}"

    # initial load
    if not spark.catalog.tableExists(target_table):
        df.write.format("delta")\
          .mode("errorifexists")\
          .saveAsTable(target_table)
        print(f"{target_table} : Created Successfully")

    # Incremental Load
    else:
        delta_table = DeltaTable.forName(spark, target_table)

        # dynamic MERGE condition
        merge_condition = " AND ".join([f"t.{key} = s.{key}" for key in primary_keys])

        # Identify Business Columns
        business_columns = [
            c for c in df.columns
            if c not in primary_keys
            and not c.startswith("_")
            and c != "updated_at"
        ]

        # Detect conflicting records with same version
        if business_columns:
            differences = reduce(
                lambda a, b: a | b,
                [
                    ~col(f"s.{c}").eqNullSafe(
                        F.col(f"t.{c}")
                    )
                    for c in business_columns
                ]
            )

            conflicts = (
                df.alias("s")
                .join(
                    delta_table.toDF().alias("t"),
                    primary_keys,
                    "inner"
                )
                .filter(
                    (
                        col("s.updated_at") ==
                        col("t.updated_at")
                    ) & differences
                )
            )

            if conflicts.limit(1).count() > 0:
                raise ValueError(
                    f"Conflicting version in {target_table}"
                )

        # Perform Delta MERGE
        (
            delta_table.alias("t")
            .merge(
                df.alias("s"),
                merge_condition
            )
            .whenMatchedUpdateAll(
                condition="s.updated_at > t.updated_at"
            )
            .whenNotMatchedInsertAll()
            .execute()
        )

        print(f"{target_table}: UPSERT completed")



# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


def write_bronze_audit(
    record,
    expected_rows,
    actual_rows,
    status,
    error_message=None
):

    # Read audit table schema
    audit_schema = spark.table(
        "dbo.bronze_processing_audit"
    ).schema

    # Prepare audit record
    audit_data = [
        (
            record["source_system"],
            record["ingestion_run_id"],
            int(record["config_id"]),
            record["dataset_name"],
            record["batch_id"],
            record["business_date"],
            record["source_file_path"],
            expected_rows,
            actual_rows,
            status,
            datetime.now(timezone.utc),
            error_message
        )
    ]

    # Create audit DataFrame
    audit_df = spark.createDataFrame(
        audit_data,
        schema=audit_schema
    )

    # Read audit Delta table
    audit_table = DeltaTable.forName(
        spark,
        "dbo.bronze_processing_audit"
    )

    # Insert or update audit record
    (
        audit_table.alias("t")
        .merge(
            audit_df.alias("s"),
            """
            t.source_system = s.source_system
            AND t.ingestion_run_id = s.ingestion_run_id
            AND t.config_id = s.config_id
            """
        )
        .whenMatchedUpdateAll(
            condition="t.processing_status <> 'SUCCESS'"
        )
        .whenNotMatchedInsertAll()
        .execute()
    )

    print(
        f"{record['dataset_name']}: "
        f"Audit updated - {status}"
    )


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
