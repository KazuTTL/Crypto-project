import sys
import logging
from pyspark.sql.functions import col, from_unixtime, to_timestamp
from pyspark.sql.types import DoubleType

# Import cấu hình và utils
from silver_config import get_silver_config
from spark_utils import get_spark_session

# Cấu hình logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    handlers=[logging.StreamHandler(sys.stdout)]
)
logger = logging.getLogger("silver_job")

def clean_and_transform_data(df):
    """
    Ép kiểu dữ liệu và chuyển đổi timestamp
    """
    return df \
        .withColumn("price", col("price").cast(DoubleType())) \
        .withColumn("quantity", col("quantity").cast(DoubleType())) \
        .withColumn("trade_timestamp", to_timestamp(from_unixtime(col("trade_time") / 1000)))

def validate_data(df):
    """
    Kiểm tra chất lượng dữ liệu: thêm cờ is_valid
    Dữ liệu hợp lệ: price > 0, quantity > 0, không có giá trị null ở cột quan trọng
    """
    condition = (col("price") > 0) & (col("quantity") > 0) & \
                col("trade_id").isNotNull() & col("symbol").isNotNull()
    return df.withColumn("is_valid", condition)

def main():
    config = get_silver_config()
    
    # Kiểm tra quyền Azure
    if not config.get("use_local_fs", False) and (not config["storage_account_name"] or not config["storage_account_key"]):
        logger.error("Lỗi: Vui lòng điền đầy đủ thông tin Azure Storage credentials vào file .env!")
        sys.exit(1)
        
    logger.info("----- KHỞI ĐỘNG SILVER STREAMING JOB -----")
    logger.info(f"Đọc dữ liệu Bronze: {config['adls_bronze_path']}")
    logger.info(f"Ghi dữ liệu Silver (Delta): {config['adls_silver_path']}")
    logger.info(f"Ghi dữ liệu lỗi (DLQ): {config['adls_dlq_path']}")
    
    spark = get_spark_session(
        app_name="Binance-Silver-Job",
        storage_account_name=config["storage_account_name"],
        storage_account_key=config["storage_account_key"],
        use_local_fs=config.get("use_local_fs", False)
    )
    
    # Đọc batch 1 lần để lấy schema từ Parquet (Yêu cầu của Spark Streaming với thư mục)
    try:
        sample_df = spark.read.parquet(config["adls_bronze_path"])
        bronze_schema = sample_df.schema
        logger.info("Đã trích xuất schema thành công từ Bronze.")
    except Exception as e:
        logger.error(f"Lỗi: Không thể đọc schema từ thư mục Bronze. Đảm bảo dữ liệu Bronze đã được sinh ra. Chi tiết lỗi: {e}")
        sys.exit(1)
        
    # 1. Đọc dữ liệu từ thư mục Parquet
    logger.info("Dang doc du lieu Bronze...")
    if config.get("use_local_fs", False):
        df_raw = spark.read.parquet(config["adls_bronze_path"])
        df_transformed = clean_and_transform_data(df_raw)
        df_validated = validate_data(df_transformed)
        df_good = df_validated.filter(col("is_valid") == True).drop("is_valid").dropDuplicates(["trade_id"])
        df_bad = df_validated.filter(col("is_valid") == False).drop("is_valid")
        
        logger.info("Bat dau ghi du lieu Silver...")
        df_good.write.format("delta").partitionBy("symbol").mode("append").save(config["adls_silver_path"])
        if df_bad.count() > 0:
            df_bad.write.format("parquet").mode("append").save(config["adls_dlq_path"])
        logger.info("Silver Job Hoan Thanh (Batch Local Mode).")
        return

    df_raw = spark.readStream \
        .format("parquet") \
        .schema(bronze_schema) \
        .load(config["adls_bronze_path"])
        
    # 2. Xử lý và làm sạch dữ liệu
    df_transformed = clean_and_transform_data(df_raw)
    
    # 3. Phân loại chất lượng dữ liệu (Data Quality - DLQ Pattern)
    df_validated = validate_data(df_transformed)
    
    # Tách dữ liệu hợp lệ và khử trùng lặp
    df_good = df_validated.filter(col("is_valid") == True).drop("is_valid")
    df_good = df_good \
        .withWatermark("trade_timestamp", "10 minutes") \
        .dropDuplicates(["trade_id", "trade_timestamp"])
        
    # Tách dữ liệu không hợp lệ
    df_bad = df_validated.filter(col("is_valid") == False).drop("is_valid")
    
    # 4. Ghi stream dữ liệu sạch vào Silver bằng Delta Lake
    logger.info("Bat dau ghi du lieu Silver...")
    query_good = df_good.writeStream \
        .format("delta") \
        .option("checkpointLocation", config["adls_checkpoint_path"]) \
        .partitionBy("symbol") \
        .outputMode("append") \
        .trigger(availableNow=True) \
        .start(config["adls_silver_path"])
        
    # 5. Ghi stream dữ liệu lỗi vào DLQ
    dlq_checkpoint = config["adls_checkpoint_path"].replace("/silver/", "/dlq_silver/")
    logger.info("Bat dau ghi du lieu loi vao DLQ...")
    query_bad = df_bad.writeStream \
        .format("parquet") \
        .option("checkpointLocation", dlq_checkpoint) \
        .outputMode("append") \
        .trigger(availableNow=True) \
        .start(config["adls_dlq_path"])
        
    logger.info("Silver Job dang chay...")
    try:
        query_good.awaitTermination()
        query_bad.awaitTermination()
    except KeyboardInterrupt:
        logger.info("Dang dung Silver Job...")
        for q in spark.streams.active:
            q.stop()
        logger.info("Silver Job da dung.")

if __name__ == "__main__":
    main()
