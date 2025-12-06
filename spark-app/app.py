"""
Spark Streaming Real-Time Consumer avec Triple Write
1. Console (debug)
2. MinIO (archivage froid en Parquet partitionné par date)
"""
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, from_json, current_timestamp, unix_timestamp,
    to_date, year, month, dayofmonth
)
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, LongType
import config

def create_spark_session():
    """Crée session Spark avec packages Kafka + S3A pour MinIO"""
    return (SparkSession.builder
        .appName("Vianova Real-Time Pipeline - Phase Ingestion")
        
        # PACKAGES NÉCESSAIRES
        .config("spark.jars.packages", 
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,"
            "org.apache.hadoop:hadoop-aws:3.3.4,"
            "com.amazonaws:aws-java-sdk-bundle:1.12.262")
        
        # CONFIGURATION MINIO (S3-compatible)
        .config("spark.hadoop.fs.s3a.endpoint", config.MINIO_ENDPOINT)
        .config("spark.hadoop.fs.s3a.access.key", config.MINIO_ACCESS_KEY)
        .config("spark.hadoop.fs.s3a.secret.key", config.MINIO_SECRET_KEY)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        
        # OPTIMISATIONS REAL-TIME
        .config("spark.sql.shuffle.partitions", config.SHUFFLE_PARTITIONS)
        .config("spark.default.parallelism", config.SPARK_PARALLELISM)
        .config("spark.streaming.kafka.maxRatePerPartition", 1000)
        
        # Performance
        .config("spark.executor.memory", "2g")
        .config("spark.driver.memory", "1g")
        .config("spark.sql.adaptive.enabled", "true")
        
        .getOrCreate()
    )

def define_schema():
    """Schéma des messages Kafka"""
    return StructType([
        StructField("data", StructType([
            StructField("deviceId", StringType(), True),
            StructField("latitude", DoubleType(), True),
            StructField("longitude", DoubleType(), True),
            StructField("speed", DoubleType(), True),
            StructField("timestamp", LongType(), True),
        ]), True),
        StructField("received_at", StringType(), True),
        StructField("source", StringType(), True)
    ])

def main():
    """Pipeline Real-Time avec Triple Write"""
    
    # 1. Initialisation Spark
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")
    
    print("=" * 80)
    print("🚀 VIANOVA REAL-TIME PIPELINE - PHASE INGESTION")
    print("=" * 80)
    print(f"📥 Kafka: {config.KAFKA_BOOTSTRAP_SERVERS} → Topic: {config.KAFKA_TOPIC}")
    print(f"📦 MinIO: {config.MINIO_ENDPOINT} → Bucket: {config.MINIO_RAW_BUCKET}")
    print(f"⏱️  Micro-batch: {config.MICRO_BATCH_INTERVAL}")
    print(f"⚡ Parallelism: {config.SPARK_PARALLELISM}")
    print("=" * 80)
    
    schema = define_schema()
    
    # 2. LECTURE KAFKA STREAM
    kafka_stream = (spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", config.KAFKA_BOOTSTRAP_SERVERS)
        .option("subscribe", config.KAFKA_TOPIC)
        .option("startingOffsets", "latest")
        .option("maxOffsetsPerTrigger", config.MAX_OFFSETS_PER_TRIGGER)
        .option("failOnDataLoss", "false")
        .load()
    )
    
    # 3. PARSING & TRANSFORMATION
    positions_stream = (kafka_stream
        .select(
            col("timestamp").alias("kafka_timestamp"),
            from_json(col("value").cast("string"), schema).alias("payload")
        )
        .select(
            col("payload.data.deviceId").alias("device_id"),
            col("payload.data.latitude").alias("latitude"),
            col("payload.data.longitude").alias("longitude"),
            col("payload.data.speed").alias("speed"),
            (col("payload.data.timestamp") / 1000).cast("timestamp").alias("gps_timestamp"),
            col("payload.received_at").alias("received_at"),
            col("kafka_timestamp"),
            current_timestamp().alias("processed_at")
        )
        # Calcul latence
        .withColumn("latency_seconds", 
            unix_timestamp("processed_at") - unix_timestamp("gps_timestamp"))
        
        # AJOUT COLONNES DE PARTITIONNEMENT PAR DATE
        .withColumn("date", to_date("gps_timestamp"))
        .withColumn("year", year("gps_timestamp"))
        .withColumn("month", month("gps_timestamp"))
        .withColumn("day", dayofmonth("gps_timestamp"))
    )
    
    # 4. WRITE #1 - CONSOLE (Debug Real-Time)
    print("\n✅ Démarrage Write #1 : Console (Debug)\n")
    query_console = (positions_stream
        .writeStream
        .outputMode("append")
        .format("console")
        .option("truncate", "false")
        .option("numRows", 10)
        .trigger(processingTime=config.MICRO_BATCH_INTERVAL)
        .start()
    )
    
    # 5. WRITE #2 - MINIO PARQUET (Archivage Froid)
    print("✅ Démarrage Write #2 : MinIO Parquet (Archivage)\n")
    
    minio_path = f"s3a://{config.MINIO_RAW_BUCKET}/raw-positions"
    checkpoint_path = f"s3a://{config.MINIO_RAW_BUCKET}/checkpoints/streaming"
    
    query_minio = (positions_stream
        .writeStream
        .outputMode("append")
        .format("parquet")
        
        # PARTITIONNEMENT PAR DATE (year=2025/month=11/day=26/)
        .partitionBy("year", "month", "day")
        
        # Chemins MinIO
        .option("path", minio_path)
        .option("checkpointLocation", checkpoint_path)
        
        # Trigger : toutes les 2 secondes (comme config)
        .trigger(processingTime=config.MICRO_BATCH_INTERVAL)
        
        .start()
    )
    
    print("=" * 80)
    print("✅ PIPELINE DÉMARRÉ - Triple Write Actif:")
    print(f"   1. Console    → Affichage temps réel (debug)")
    print(f"   2. MinIO      → {minio_path}")
    print(f"      Format     : Parquet partitionné par année/mois/jour")
    print(f"      Checkpoint : {checkpoint_path}")
    print("=" * 80)
    print("\n📊 En attente de messages Kafka...\n")
    
    # 6. ATTENTE (bloquant) - Les deux queries tournent en parallèle
    query_console.awaitTermination()

if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        print("\n\n⚠️ Arrêt du pipeline...")
    except Exception as e:
        print(f"\n❌ ERREUR FATALE: {e}")
        import traceback
        traceback.print_exc()
        raise