import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import col

def main():
    if len(sys.argv) < 3:
        print("Usage: process_applications.py <input_path> <output_path>")
        sys.exit(-1)

    input_path = sys.argv[1]
    output_path = sys.argv[2]

    spark = SparkSession.builder \
        .appName("ProcessApplications") \
        .getOrCreate()

    df = spark.read.option("header", "true").option("inferSchema", "true").csv(input_path)
    processed_df = df.filter((col("decision_status") == "approved") & (col("credit_score") >= 600))
    processed_df.write.mode("overwrite").parquet(output_path)
    spark.stop()

if __name__ == "__main__":
    main()