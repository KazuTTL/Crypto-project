import sys
import logging
from pyspark.sql.functions import col, current_timestamp, to_date, from_unixtime, hour

# Import các config và helper
from bronze_config import get_bronze_config
from spark_utils import get_spark_session, load_avro_schema_str, decode_avro_stream

# Cấu hình logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    handlers=[logging.StreamHandler(sys.stdout)]
)
logger = logging.getLogger("bronze_job")

def main():
    # 1. Tải cấu hình
    config = get_bronze_config()
    
    # Kiểm tra quyền Azure
    if not config["storage_account_name"] or not config["storage_account_key"]:
        logger.error("Loi: Vui long dien day du thong tin Azure Storage credentials vao file .env truoc khi chay!")
        sys.exit(1)
        
    logger.info("----- KHOI DONG BRONZE STREAMING JOB -----")
    logger.info(f"Kafka servers: {config['kafka_bootstrap_servers']}")
    logger.info(f"Kafka topic: {config['kafka_topic']}")
    logger.info(f"ADLS Gen2 Destination: {config['adls_bronze_path']}")
    logger.info(f"ADLS Gen2 Checkpoint: {config['adls_checkpoint_path']}")
    logger.info(f"Avro Schema path: {config['schema_path']}")
    
    # 2. Khởi tạo Spark Session
    spark = get_spark_session(
        app_name="Binance-Bronze-Job",
        storage_account_name=config["storage_account_name"],
        storage_account_key=config["storage_account_key"],
        use_local_fs=config.get("use_local_fs", False)
    )
    
    # 3. Load Avro Schema string
    try:
        schema_str = load_avro_schema_str(config["schema_path"])
        logger.info("Nap Avro Schema thanh cong.")
    except Exception as e:
        logger.error(f"Loi khi doc Avro Schema: {e}")
        sys.exit(1)
        
    # 4. Đọc Stream từ Kafka
    logger.info("Dang thiet lap ket noi doc stream tu Kafka...")
    df_raw = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", config["kafka_bootstrap_servers"]) \
        .option("subscribe", config["kafka_topic"]) \
        .option("startingOffsets", "earliest") \
        .load()
        
    # 5. Giải mã payload Avro
    df_decoded = decode_avro_stream(df_raw, schema_str)
    
    # 6. Thêm các trường metadata và phân vùng thời gian
    # Chuyển đổi trade_time (millisecond epoch) sang timestamp của Spark để lấy date và hour
    df_with_metadata = df_decoded \
        .withColumn("processing_time", current_timestamp()) \
        .withColumn("date", to_date(from_unixtime((col("trade_time") / 1000).cast("long")))) \
        .withColumn("hour", hour(from_unixtime((col("trade_time") / 1000).cast("long"))))
        
    # 7. Ghi stream vào S3 dưới dạng Parquet file, phân vùng theo ngày/giờ
    logger.info("Bat dau ghi stream...")
    query = df_with_metadata.writeStream \
        .format("parquet") \
        .option("path", config["adls_bronze_path"]) \
        .option("checkpointLocation", config["adls_checkpoint_path"]) \
        .partitionBy("date", "hour") \
        .outputMode("append") \
        .trigger(availableNow=True) \
        .start()
        
    logger.info("Bronze Job dang chay...")
    try:
        query.awaitTermination()
    except KeyboardInterrupt:
        logger.info("Dang dung Bronze Streaming Job...")
        query.stop()
        logger.info("Bronze Streaming Job da dung.")

if __name__ == "__main__":
    main()
