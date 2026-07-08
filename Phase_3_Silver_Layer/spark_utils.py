import os
from pyspark.sql import SparkSession

def get_spark_session(app_name, aws_access_key, aws_secret_key):
    """
    Khởi tạo SparkSession và cấu hình các connector cho AWS S3 và Delta Lake
    """
    # Thiết lập thư mục Hadoop giả lập cho Windows
    hadoop_home = "hadoop"
    if not os.path.exists(hadoop_home):
        hadoop_home = os.path.join("..", "hadoop")
    
    hadoop_home_abs = os.path.abspath(hadoop_home)
    os.environ["HADOOP_HOME"] = hadoop_home_abs
    os.environ["PATH"] = os.path.join(hadoop_home_abs, "bin") + os.pathsep + os.environ.get("PATH", "")

    packages = [
        "io.delta:delta-spark_2.12:3.1.0",
        "org.apache.hadoop:hadoop-aws:3.3.4"
    ]
    
    spark = SparkSession.builder \
        .appName(app_name) \
        .config("spark.jars.packages", ",".join(packages)) \
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
        .config("spark.streaming.stopActiveGracefullyOnShutdown", "true") \
        .getOrCreate()
        
    # Cấu hình quyền truy cập AWS S3
    hadoop_conf = spark._jsc.hadoopConfiguration()
    hadoop_conf.set("fs.s3a.access.key", aws_access_key)
    hadoop_conf.set("fs.s3a.secret.key", aws_secret_key)
    hadoop_conf.set("fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    hadoop_conf.set("fs.s3a.endpoint", "s3.ap-southeast-1.amazonaws.com")
    
    # Bỏ qua SSL verify nếu cần thiết
    hadoop_conf.set("fs.s3a.connection.ssl.enabled", "true")
    
    return spark
