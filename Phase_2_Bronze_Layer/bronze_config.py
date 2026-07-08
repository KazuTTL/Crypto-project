import os
from dotenv import load_dotenv

# Tìm kiếm và load file .env từ các đường dẫn khả thi
current_dir = os.path.dirname(os.path.abspath(__file__))
root_dir = os.path.dirname(current_dir)

possible_env_paths = [
    os.path.join(root_dir, "Phase_1_Data_ingestion", ".env"),
    os.path.join(current_dir, ".env"),
    os.path.join(os.getcwd(), ".env"),
    os.path.join(os.getcwd(), "Phase_1_Data_ingestion", ".env")
]

for path in possible_env_paths:
    if os.path.exists(path):
        load_dotenv(path)
        break
else:
    load_dotenv()

def get_bronze_config():
    """
    Trả về cấu hình cho job PySpark Streaming Bronze Layer
    """
    kafka_bootstrap_servers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    kafka_topic = os.getenv("KAFKA_TOPIC", "crypto-trades")
    
    schema_path = os.getenv("AVRO_SCHEMA_PATH", "schemas/trade_schema.avsc")
    
    # Giữ đường dẫn tương đối
    if not os.path.isabs(schema_path):
        if os.path.exists(schema_path):
            pass
        elif os.path.exists(os.path.join("Phase_1_Data_ingestion", schema_path)):
            schema_path = os.path.join("Phase_1_Data_ingestion", schema_path)
        elif os.path.exists(os.path.join("schemas", "trade_schema.avsc")):
            schema_path = os.path.join("schemas", "trade_schema.avsc")
        elif os.path.exists(os.path.join("..", "schemas", "trade_schema.avsc")):
            schema_path = os.path.join("..", "schemas", "trade_schema.avsc")
        else:
            schema_path = os.path.join("schemas", "trade_schema.avsc")
            
    aws_access_key = os.getenv("AWS_ACCESS_KEY_ID")
    aws_secret_key = os.getenv("AWS_SECRET_ACCESS_KEY")
    bucket_name = os.getenv("S3_BUCKET_NAME", "crypto-project-bucket")
    
    # Path trên S3
    s3_bronze_path = f"s3a://{bucket_name}/bronze/"
    s3_checkpoint_path = f"s3a://{bucket_name}/checkpoints/bronze/"
    
    return {
        "kafka_bootstrap_servers": kafka_bootstrap_servers,
        "kafka_topic": kafka_topic,
        "schema_path": schema_path,
        "aws_access_key": aws_access_key,
        "aws_secret_key": aws_secret_key,
        "s3_bronze_path": s3_bronze_path,
        "s3_checkpoint_path": s3_checkpoint_path
    }
