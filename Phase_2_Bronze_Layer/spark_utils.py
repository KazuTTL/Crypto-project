import json
from pyspark.sql import SparkSession
from pyspark.sql.functions import col
from pyspark.sql.avro.functions import from_avro

def get_spark_session(app_name, aws_access_key, aws_secret_key):
    """
    Khởi tạo SparkSession và cấu hình cac connector cho Kafka, S3 và Avro
    """
    import os
    # Thiết lập thư mục Hadoop giả lập cho Windows (chứa winutils.exe và hadoop.dll)
    # Mã nguồn sử dụng đường dẫn tương đối, nhưng tự động chuyển đổi sang tuyệt đối tại runtime để đáp ứng yêu cầu của JVM
    hadoop_home = "hadoop"
    if not os.path.exists(hadoop_home):
        hadoop_home = os.path.join("..", "hadoop")
    
    hadoop_home_abs = os.path.abspath(hadoop_home)
    os.environ["HADOOP_HOME"] = hadoop_home_abs
    os.environ["PATH"] = os.path.join(hadoop_home_abs, "bin") + os.pathsep + os.environ.get("PATH", "")



    packages = [
        "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0",
        "org.apache.hadoop:hadoop-aws:3.3.4",
        "org.apache.spark:spark-avro_2.12:3.5.0"
    ]
    
    spark = SparkSession.builder \
        .appName(app_name) \
        .config("spark.jars.packages", ",".join(packages)) \
        .config("spark.streaming.stopActiveGracefullyOnShutdown", "true") \
        .getOrCreate()
        
    # Cấu hình quyền truy cập AWS S3 trong Hadoop
    hadoop_conf = spark._jsc.hadoopConfiguration()
    hadoop_conf.set("fs.s3a.access.key", aws_access_key)
    hadoop_conf.set("fs.s3a.secret.key", aws_secret_key)
    hadoop_conf.set("fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    hadoop_conf.set("fs.s3a.endpoint", "s3.ap-southeast-1.amazonaws.com")
    
    # Bỏ qua SSL verify nếu cần thiết (tranh lỗi SSL certificate với AWS S3 ở một số môi trường)
    hadoop_conf.set("fs.s3a.connection.ssl.enabled", "true")
    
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
