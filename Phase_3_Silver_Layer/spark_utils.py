import os
import sys
from pyspark.sql import SparkSession

def get_spark_session(app_name, storage_account_name, storage_account_key, use_local_fs=False):
    """
    Khởi tạo SparkSession và cấu hình các connector cho Azure ADLS Gen2 và Delta Lake
    """
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

    # Thiết lập thư mục Hadoop giả lập cho Windows
    hadoop_home = "hadoop"
    if not os.path.exists(hadoop_home):
        hadoop_home = os.path.join("..", "hadoop")
    
    hadoop_home_abs = os.path.abspath(hadoop_home)
    os.environ["HADOOP_HOME"] = hadoop_home_abs
    os.environ["PATH"] = os.path.join(hadoop_home_abs, "bin") + os.pathsep + os.environ.get("PATH", "")

    packages = [
        "io.delta:delta-spark_2.12:3.1.0"
    ]
    if not use_local_fs:
        packages.append("org.apache.hadoop:hadoop-azure:3.3.4")

    
    spark = SparkSession.builder \
        .appName(app_name) \
        .config("spark.jars.packages", ",".join(packages)) \
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
        .config("spark.streaming.stopActiveGracefullyOnShutdown", "true") \
        .getOrCreate()
        
    # Cấu hình quyền truy cập Azure ADLS Gen2 nếu không sử dụng local fs
    if not use_local_fs and storage_account_name and storage_account_key:
        hadoop_conf = spark._jsc.hadoopConfiguration()
        hadoop_conf.set(f"fs.azure.account.key.{storage_account_name}.dfs.core.windows.net", storage_account_key)
        hadoop_conf.set("fs.abfs.impl", "org.apache.hadoop.fs.azurebfs.AzureBlobFileSystem")
    
    return spark
