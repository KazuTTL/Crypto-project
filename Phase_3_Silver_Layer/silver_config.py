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

def get_silver_config():
    """
    Trả về cấu hình cho job PySpark Silver Layer
    """
    aws_access_key = os.getenv("AWS_ACCESS_KEY_ID")
    aws_secret_key = os.getenv("AWS_SECRET_ACCESS_KEY")
    bucket_name = os.getenv("S3_BUCKET_NAME", "crypto-project-bucket")
    
    # Path trên S3
    s3_bronze_path = f"s3a://{bucket_name}/bronze/"
    s3_silver_path = f"s3a://{bucket_name}/silver/"
    s3_dlq_path = f"s3a://{bucket_name}/dlq/silver/"
    s3_checkpoint_path = f"s3a://{bucket_name}/checkpoints/silver/"
    
    return {
        "aws_access_key": aws_access_key,
        "aws_secret_key": aws_secret_key,
        "s3_bronze_path": s3_bronze_path,
        "s3_silver_path": s3_silver_path,
        "s3_dlq_path": s3_dlq_path,
        "s3_checkpoint_path": s3_checkpoint_path
    }
