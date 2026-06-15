from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, ArrayType
from pyspark.sql.functions import from_json, col, explode

def main():
    spark = SparkSession.builder \
        .appName("KafkaSparkStreaming") \
        .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.3.2") \
        .getOrCreate()


    document_schema = StructType([
        StructField("type", StringType(), True),
        StructField("status", StringType(), True)
    ])

    schema = StructType([
        StructField("application_id", StringType(), True),
        StructField("customer", StructType([
            StructField("customer_id", StringType(), True),
            StructField("region", StringType(), True)
        ])),
        StructField("loan", StructType([
            StructField("amount", IntegerType(), True),
            StructField("term_months", IntegerType(), True)
        ])),
        StructField("scoring", StructType([
            StructField("score", IntegerType(), True),
            StructField("risk_level", StringType(), True)
        ])),
        StructField("documents", ArrayType(document_schema), True),
        StructField("decision_status", StringType(), True),
        StructField("submitted_at", StringType(), True)
    ])


    kafka_df = spark \
        .readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", "rc1a-olhu99a9251hba8b.mdb.yandexcloud.net:9091") \
        .option("subscribe", "applications_json") \
        .option("kafka.security.protocol", "SASL_SSL") \
        .option("kafka.sasl.mechanism", "SCRAM-SHA-512") \
        .option("kafka.sasl.jaas.config", 'org.apache.kafka.common.security.scram.ScramLoginModule required username="client_user" password="Admin@1234";') \
        .option("kafka.ssl.truststore.location", "/etc/ssl/certs/java/cacerts") \
        .option("kafka.ssl.truststore.password", "changeit") \
        .load()

   
    raw_json_df = kafka_df.selectExpr("CAST(value AS STRING) as json_payload")
    parsed_df = raw_json_df.withColumn("data", from_json(col("json_payload"), schema)).select("data.*")

   
    flat_df = parsed_df.select(
        col("application_id"),
        col("customer.customer_id").alias("customer_id"),
        col("customer.region").alias("customer_region"),
        col("loan.amount").alias("loan_amount"),
        col("loan.term_months").alias("loan_term_months"),
        col("scoring.score").alias("scoring_score"),
        col("scoring.risk_level").alias("scoring_risk_level"),
        explode(col("documents")).alias("doc"),  
        col("decision_status"),
        col("submitted_at")
    ).select(
        col("application_id"),
        col("customer_id"),
        col("customer_region"),
        col("loan_amount"),
        col("loan_term_months"),
        col("scoring_score"),
        col("scoring_risk_level"),
        col("doc.type").alias("document_type"),
        col("doc.status").alias("document_status"),
        col("decision_status"),
        col("submitted_at")
    )


    query = flat_df \
        .writeStream \
        .format("parquet") \
        .option("checkpointLocation", "s3a://my-etl-bucket/checkpoints/kafka_to_s3") \
        .option("path", "s3a://my-etl-bucket/processed/kafka_flat_parquet") \
        .outputMode("append") \
        .start()

    query.awaitTermination()

if __name__ == "__main__":
    main()