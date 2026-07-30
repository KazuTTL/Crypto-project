import time
from pyspark.sql.functions import col

from gold_config import get_gold_config
from spark_utils import get_spark_session
from aggregations import compute_ohlcv

def run_gold_job():
    """
    Chạy job Spark Structured Streaming để tổng hợp dữ liệu OHLCV
    Đọc từ Silver Layer và ghi ra Gold Layer
    """
    print("Bắt đầu khởi tạo Gold Job...")
    
    # 1. Lấy cấu hình
    config = get_gold_config()
    print(f"Sử dụng Local FS: {config['use_local_fs']}")
    print(f"Đọc dữ liệu từ Silver: {config['adls_silver_path']}")
    print(f"Ghi dữ liệu ra Gold (1m): {config['adls_gold_1m_path']}")
    print(f"Ghi dữ liệu ra Gold (5m): {config['adls_gold_5m_path']}")

    # 2. Khởi tạo Spark Session
    spark = get_spark_session(config=config)
    print("Đã khởi tạo Spark Session với Delta Lake!")

    # 3. Đọc dữ liệu từ Silver Layer dưới dạng Stream
    print("Đang cấu hình đọc luồng Delta từ Silver...")
    silver_stream_df = spark.readStream \
        .format("delta") \
        .load(config['adls_silver_path'])
        
    # Đảm bảo có các cột cần thiết (trade_timestamp kiểu timestamp, price kiểu double)
    silver_stream_df = silver_stream_df \
        .withColumn("trade_timestamp", col("trade_timestamp").cast("timestamp")) \
        .withColumn("price", col("price").cast("double")) \
        .withColumn("quantity", col("quantity").cast("double"))

    # 4. Thực hiện các Aggregations
    
    # Tính nến 1 phút
    ohlcv_1m_df = compute_ohlcv(silver_stream_df, "1 minute")
    
    # Tính nến 5 phút
    ohlcv_5m_df = compute_ohlcv(silver_stream_df, "5 minutes")

    # 5. Cấu hình ghi dữ liệu ra Gold Layer (ghi dưới dạng Delta)
    print("Đang cấu hình ghi luồng Delta ra Gold...")
    
    # Ghi nến 1 phút
    query_1m = ohlcv_1m_df.writeStream \
        .format("delta") \
        .outputMode("append") \
        .option("checkpointLocation", config['adls_checkpoint_path_1m']) \
        .trigger(processingTime="1 minute") \
        .start(config['adls_gold_1m_path'])
        
    # Ghi nến 5 phút
    query_5m = ohlcv_5m_df.writeStream \
        .format("delta") \
        .outputMode("append") \
        .option("checkpointLocation", config['adls_checkpoint_path_5m']) \
        .trigger(processingTime="1 minute") \
        .start(config['adls_gold_5m_path'])

    print("Gold Job đang chạy. Nhấn Ctrl+C để dừng.")
    
    try:
        # Giữ job chạy
        spark.streams.awaitAnyTermination()
    except KeyboardInterrupt:
        print("Đang dừng các streams...")
        query_1m.stop()
        query_5m.stop()
        print("Đã dừng Gold Job thành công.")

if __name__ == "__main__":
    run_gold_job()
