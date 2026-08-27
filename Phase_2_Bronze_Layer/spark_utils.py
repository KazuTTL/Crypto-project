import os
import sys
import json
from pyspark.sql import SparkSession
from pyspark.sql.functions import col
from pyspark.sql.avro.functions import from_avro

def get_spark_session(app_name, storage_account_name, storage_account_key, use_local_fs=False):
    """
    Khởi tạo SparkSession và cấu hình các connector cho Kafka, Azure ADLS Gen2 và Avro
    """
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

    # Thiết lập thư mục Hadoop giả lập cho Windows (chứa winutils.exe và hadoop.dll)
    # Mã nguồn sử dụng đường dẫn tương đối, nhưng tự động chuyển đổi sang tuyệt đối tại runtime để đáp ứng yêu cầu của JVM
    hadoop_home = "hadoop"
    if not os.path.exists(hadoop_home):
        hadoop_home = os.path.join("..", "hadoop")
    
    hadoop_home_abs = os.path.abspath(hadoop_home)
    os.environ["HADOOP_HOME"] = hadoop_home_abs
    os.environ["PATH"] = os.path.join(hadoop_home_abs, "bin") + os.pathsep + os.environ.get("PATH", "")

    packages = [
        "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0",    # Đọc stream từ Kafka
        "org.apache.spark:spark-avro_2.12:3.5.0"               # Giải mã dữ liệu Avro
    ]
    if not use_local_fs:
        packages.append("org.apache.hadoop:hadoop-azure:3.3.4") # Kết nối Azure ADLS Gen2

    # Spark Session
    spark = SparkSession.builder \
        .appName(app_name) \
        .config("spark.jars.packages", ",".join(packages)) \
        .config("spark.streaming.stopActiveGracefullyOnShutdown", "true") \
        .getOrCreate()
        
    # Cấu hình quyền truy cập Azure ADLS Gen2 trong Hadoop nếu không dùng local fs
    if not use_local_fs and storage_account_name and storage_account_key:
        hadoop_conf = spark._jsc.hadoopConfiguration()
        hadoop_conf.set(f"fs.azure.account.key.{storage_account_name}.dfs.core.windows.net", storage_account_key)
        hadoop_conf.set("fs.abfs.impl", "org.apache.hadoop.fs.azurebfs.AzureBlobFileSystem")
    
    return spark

def load_avro_schema_str(schema_path):
    """
    Đọc file schema Avro (.avsc) và trả về dạng chuỗi JSON string
    """
    with open(schema_path, "r") as f:
        schema_json = json.load(f)
    return json.dumps(schema_json)

def decode_avro_stream(df, schema_str):
    """
    Giải mã value từ Kafka DataFrame từ binary Avro sang các trường tương ứng
    """
    # Giải mã cột binary 'value' bằng từ khóa from_avro
    return df.select(from_avro(col("value"), schema_str).alias("data")).select("data.*")
