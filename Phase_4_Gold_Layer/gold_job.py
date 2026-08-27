import sys
import logging
from pyspark.sql.functions import col

from gold_config import get_gold_config
from spark_utils import get_spark_session
from aggregations import compute_ohlcv

# Cấu hình logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    handlers=[logging.StreamHandler(sys.stdout)]
)
logger = logging.getLogger("gold_job")

def run_gold_job():
    """
    Chạy job Spark Structured Streaming để tổng hợp dữ liệu OHLCV
    Đọc từ Silver Layer và ghi ra Gold Layer
    """
    logger.info("Bắt đầu khởi tạo Gold Job...")
    
    # 1. Lấy cấu hình
    config = get_gold_config()
    logger.info(f"Sử dụng Local FS: {config['use_local_fs']}")
    logger.info(f"Đọc dữ liệu từ Silver: {config['adls_silver_path']}")
    logger.info(f"Ghi dữ liệu ra Gold (1m): {config['adls_gold_1m_path']}")
    logger.info(f"Ghi dữ liệu ra Gold (5m): {config['adls_gold_5m_path']}")

    # 2. Khởi tạo Spark Session
    spark = get_spark_session(config=config)
    logger.info("Đã khởi tạo Spark Session với Delta Lake!")

    # 3. Đọc dữ liệu từ Silver Layer
    logger.info("Dang doc du lieu tu Silver Layer...")
    if config.get("use_local_fs", False):
        silver_df = spark.read.format("delta").load(config['adls_silver_path'])
        silver_df = silver_df \
            .withColumn("trade_timestamp", col("trade_timestamp").cast("timestamp")) \
            .withColumn("price", col("price").cast("double")) \
            .withColumn("quantity", col("quantity").cast("double"))

        ohlcv_1m_df = compute_ohlcv(silver_df, "1 minute")
        ohlcv_5m_df = compute_ohlcv(silver_df, "5 minutes")

        logger.info("Ghi nến 1 minute va 5 minutes ra Gold (Delta)...")
        ohlcv_1m_df.write.format("delta").mode("overwrite").save(config['adls_gold_1m_path'])
        ohlcv_5m_df.write.format("delta").mode("overwrite").save(config['adls_gold_5m_path'])
        logger.info("Gold Job Hoan Thanh (Batch Local Mode).")
        return

    silver_stream_df = spark.readStream \
        .format("delta") \
        .load(config['adls_silver_path'])
        
    silver_stream_df = silver_stream_df \
        .withColumn("trade_timestamp", col("trade_timestamp").cast("timestamp")) \
        .withColumn("price", col("price").cast("double")) \
        .withColumn("quantity", col("quantity").cast("double"))

    ohlcv_1m_df = compute_ohlcv(silver_stream_df, "1 minute")
    ohlcv_5m_df = compute_ohlcv(silver_stream_df, "5 minutes")

    logger.info("Dang cau hinh ghi luong Delta ra Gold...")
    query_1m = ohlcv_1m_df.writeStream \
        .format("delta") \
        .outputMode("append") \
        .option("checkpointLocation", config['adls_checkpoint_path_1m']) \
        .trigger(availableNow=True) \
        .start(config['adls_gold_1m_path'])
        
    query_5m = ohlcv_5m_df.writeStream \
        .format("delta") \
        .outputMode("append") \
        .option("checkpointLocation", config['adls_checkpoint_path_5m']) \
        .trigger(availableNow=True) \
        .start(config['adls_gold_5m_path'])

    logger.info("Gold Job dang chay...")
    try:
        query_1m.awaitTermination()
        query_5m.awaitTermination()
    except KeyboardInterrupt:
        logger.info("Dang dung cac streams...")
        query_1m.stop()
        query_5m.stop()
        logger.info("Da dung Gold Job thanh cong.")

if __name__ == "__main__":
    run_gold_job()
