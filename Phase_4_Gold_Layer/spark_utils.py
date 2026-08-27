import os
import sys
import logging
from pyspark.sql import SparkSession

# Thiết lập đường dẫn python cho PySpark worker trên Windows
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

logger = logging.getLogger("gold_spark_utils")

def get_spark_session(app_name="CryptoGoldLayer", config=None):
    """
    Khởi tạo SparkSession cho Gold Layer với Delta Lake
    """
    logger.info("Khởi tạo SparkSession cho Gold Layer...")
    # Thiết lập thư mục Hadoop giả lập cho Windows
    hadoop_home = "hadoop"
    if not os.path.exists(hadoop_home):
        # Kiểm tra ở thư mục cha nếu không có
        hadoop_home = os.path.join("..", "hadoop")
    
    if os.path.exists(hadoop_home):
        hadoop_home_abs = os.path.abspath(hadoop_home)
        logger.info(f"Thiết lập HADOOP_HOME tại: {hadoop_home_abs}")
        os.environ["HADOOP_HOME"] = hadoop_home_abs
        os.environ["PATH"] = os.path.join(hadoop_home_abs, "bin") + os.pathsep + os.environ.get("PATH", "")

    packages = [
        "io.delta:delta-spark_2.12:3.1.0"
    ]
    if config and not config.get("use_local_fs", True):
        packages.append("org.apache.hadoop:hadoop-azure:3.3.4")

    logger.info(f"Các package Spark được sử dụng: {packages}")

    builder = SparkSession.builder \
        .appName(app_name) \
        .config("spark.jars.packages", ",".join(packages)) \
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
        .config("spark.sql.streaming.schemaInference", "true") \
        .config("spark.streaming.stopActiveGracefullyOnShutdown", "true")

    # Nếu chạy trên Azure, cấu hình truy cập ADLS Gen2
    if config and not config.get("use_local_fs", True):
        storage_account = config.get("storage_account_name")
        storage_key = config.get("storage_account_key")
        
        if storage_account and storage_key:
            logger.info(f"Cấu hình builder Spark truy cập Azure Storage Account: {storage_account}")
            builder = builder \
                .config(f"fs.azure.account.key.{storage_account}.dfs.core.windows.net", storage_key) \
                .config("fs.azure.account.auth.type", "SharedKey") \
                .config("fs.azure.createRemoteFileSystemDuringInitialization", "true")

    # Cấu hình log level để dễ debug hơn
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    
    # Nếu chạy trên Azure, thiết lập hadoop configuration cho abfs impl
    if config and not config.get("use_local_fs", True):
        logger.info("Thiết lập hadoop configuration cho ABFS driver trên Azure...")
        hadoop_conf = spark._jsc.hadoopConfiguration()
        hadoop_conf.set("fs.abfs.impl", "org.apache.hadoop.fs.azurebfs.AzureBlobFileSystem")
        storage_account = config.get("storage_account_name")
        storage_key = config.get("storage_account_key")
        if storage_account and storage_key:
            hadoop_conf.set(f"fs.azure.account.key.{storage_account}.dfs.core.windows.net", storage_key)
    
    return spark
