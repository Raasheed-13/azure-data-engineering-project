import logging

logging.basicConfig(
    filename="pipeline.log",
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)

logging.info("Employee ETL pipeline started")
try :
    import os
    import sys
    from pathlib import Path

    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F
    from pyspark.sql import Window

    from delta import configure_spark_with_delta_pip
    from delta.tables import DeltaTable


    # 1. Create SparkSession

    builder = (
        SparkSession.builder
        .appName("EmployeeIncrementalETL")
        .master("local[*]")
        .config(
            "spark.sql.extensions",
            "io.delta.sql.DeltaSparkSessionExtension"
        )
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog"
        )
    )

    spark = configure_spark_with_delta_pip(builder).getOrCreate()

    try:
        # 2. Define paths

        delta_path = "./employee_delta"
        watermark_file = Path("watermark.txt")

        # 3. Read initial data

        initial_df = spark.read.csv(
            "employees_initial.csv",
            header=True,
            inferSchema=True
        )

        # 4. Initialize Delta target only once

        if not DeltaTable.isDeltaTable(spark, delta_path):

            (
                initial_df
                .withColumn(
                    "last_modified",
                    F.to_date("last_modified", "yyyy-MM-dd")
                )
                .write
                .format("delta")
                .mode("overwrite")
                .save(delta_path)
            )

            print("Initial Delta table created.")

        # 5. Read previous watermark

        if watermark_file.exists():
            previous_watermark = watermark_file.read_text().strip()
            if not previous_watermark:
                raise ValueError("Watermark file is empty")
        else:
            previous_watermark = "2026-12-03"

        print("Previous watermark:", previous_watermark)

        # 6. Read incremental data

        incremental_df = spark.read.csv(
            "employees_incremental.csv",
            header=True,
            inferSchema=True
        )

        # 7. Filter incremental records

        filtered_df = (
            incremental_df
            .withColumn(
                "last_modified",
                F.to_date("last_modified", "yyyy-MM-dd")
            )
            .filter(
                F.col("last_modified") > F.lit(previous_watermark)
            )
        )

        # 8. Check whether new records exist

        if filtered_df.first() is None:

            print("No new records to process")
            logging.info("No new records to process; Delta table and watermark unchanged")

        else:

            # 9. Deduplicate records

            w = (
                Window
                .partitionBy("emp_id")
                .orderBy(F.col("last_modified").desc())
            )

            dedup_df = (
                filtered_df
                .withColumn("rn", F.row_number().over(w))
                .filter(F.col("rn") == 1)
                .drop("rn")
            )

            # 10. Load Delta target

            target = DeltaTable.forPath(spark, delta_path)

            # 11. Incremental MERGE

            (
                target.alias("t")
                .merge(
                    dedup_df.alias("s"),
                    "t.emp_id = s.emp_id"
                )
                .whenMatchedUpdate(
                    condition="s.last_modified > t.last_modified",
                    set={
                        "emp_name": "s.emp_name",
                        "salary": "s.salary",
                        "last_modified": "s.last_modified"
                    }
                )
                .whenNotMatchedInsertAll()
                .execute()
            )

            print("MERGE completed successfully.")
            logging.info("Delta merge completed successfully")

            # 12. Validate target uniqueness

            target_df = spark.read.format("delta").load(delta_path)

            duplicates = (
                target_df
                .groupBy("emp_id")
                .count()
                .filter(F.col("count") > 1)
            )

            if duplicates.first() is not None:
                raise ValueError("Duplicate employee IDs found in target")

            # 13. Calculate new watermark

            new_watermark = (
                dedup_df
                .agg(F.max("last_modified").alias("max_date"))
                .first()["max_date"]
            )

            # 14. Update watermark after successful processing

            if new_watermark is not None:

                temp_file = watermark_file.with_suffix(".tmp")

                temp_file.write_text(
                    new_watermark.strftime("%Y-%m-%d")
                )

                os.replace(temp_file, watermark_file)

                print("Watermark updated:", new_watermark)

                logging.info("Watermark advanced to %s",new_watermark)
        # 15. Display final target

        print("Final Delta table:")

        (
            spark.read
            .format("delta")
            .load(delta_path)
            .orderBy("emp_id")
            .show()
        )
        

    finally:
        spark.stop()

    
except Exception:
    logging.exception("Employee ETL pipeline failed")
    raise