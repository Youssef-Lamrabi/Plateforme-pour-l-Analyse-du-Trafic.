"""
Configuration centralisée pour Spark Streaming Real-Time
"""

# ==================== KAFKA ====================
KAFKA_BOOTSTRAP_SERVERS = "kafka:9092"
KAFKA_TOPIC = "traccar_positions"

# ==================== SPARK STREAMING ====================
MICRO_BATCH_INTERVAL = "2 seconds"  # Traiter toutes les 2 secondes
MAX_OFFSETS_PER_TRIGGER = 10000     # Limiter à 10k messages par batch

# ==================== MINIO (S3-compatible) ====================
MINIO_ENDPOINT = "http://minio:9000"
MINIO_ACCESS_KEY = "admin"
MINIO_SECRET_KEY = "password123"
MINIO_RAW_BUCKET = "raw-data"       # Bucket pour archivage froid

# ==================== PARALLELISME ====================
SPARK_PARALLELISM = 12      # Ajuster selon CPU disponibles
SHUFFLE_PARTITIONS = 6      # Correspond aux partitions Kafka