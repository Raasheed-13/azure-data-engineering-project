import os
import sys

# Set Python executable for Spark
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable


from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import Window
from delta import configure_spark_with_delta_pip 
from delta.tables import DeltaTable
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
spark=configure_spark_with_delta_pip(builder).getOrCreate()
initial_df=spark.read.csv(
    "employees_initial.csv",
    header=True,
    inferSchema=True
)

incremental_df=spark.read.csv(
    "employees_incremental.csv",
    header=True,
    inferSchema=True
)

print("initial : ")
initial_df.show()


print("incremental :" )
incremental_df.show()

from pathlib import Path
watermark_file=Path("watermark.txt")
if watermark_file.exists():
    with open(watermark_file,"r") as f:
        previous_watermark=f.read().strip()
else:
    previous_watermark="2026-12-03"

filtered_df=(
    incremental_df.withColumn("last_modified",F.to_date(F.col("last_modified"),"yyyy-MM-dd")
                              ).filter(F.col("last_modified")>F.lit(previous_watermark)))

print("filtered : ")
filtered_df.show()

if filtered_df is not None:
    w=Window.partitionBy("emp_id").orderBy(F.col("last_modified").desc())
    dedup_df=filtered_df.withColumn("rn",F.row_number().over(w)).filter(F.col("rn")==1).select("emp_id","emp_name","salary","last_modified")
    print("dedup :")
    dedup_df.show()



    initial_df.withColumn("last_modified",F.to_date(F.col("last_modified"),"yyyy-MM-dd")).write.format("delta").mode("overwrite").save("./employee_delta")
    print("delta : " )
    spark.read.format("delta").load("./employee_delta").show()




    DeltaTable.forPath(spark,"./employee_delta").alias("target").merge(
        dedup_df.alias("source"),"target.emp_id = source.emp_id"
    ).whenMatchedUpdate(
            condition="source.last_modified > target.last_modified",
            set={
                "emp_name": "source.emp_name",
                "salary": "source.salary",
                "last_modified": "source.last_modified"
            }
        ).whenNotMatchedInsertAll().execute()


    print("Final Delta table:")
    spark.read.format("delta").load("./employee_delta").show()



    new_watermark=dedup_df.agg(F.max("last_modified").alias("mm")).first()["mm"]

    # print(new_watermark)


    if new_watermark is not None:
        with open("watermark.txt","w") as f:
            f.write(new_watermark.strftime("%Y-%m-%d"))
else :
    print("No new records to process")