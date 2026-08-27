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
            
    storage_account_name = os.getenv("AZURE_STORAGE_ACCOUNT_NAME", "cryptodata2026")
    storage_account_key = os.getenv("AZURE_STORAGE_ACCOUNT_KEY")
    bronze_container = os.getenv("AZURE_BRONZE_CONTAINER", "bronze")
    
    use_local_fs = os.getenv("USE_LOCAL_FS", "true").lower() == "true"
    
    if use_local_fs:
        local_lakehouse_dir = os.path.join(root_dir, "local_lakehouse")
        adls_bronze_path = os.path.join(local_lakehouse_dir, "bronze", "trades").replace("\\", "/")
        adls_checkpoint_path = os.path.join(local_lakehouse_dir, "checkpoints", "bronze").replace("\\", "/")
        os.makedirs(adls_bronze_path, exist_ok=True)
    else:
        adls_bronze_path = f"abfs://{bronze_container}@{storage_account_name}.dfs.core.windows.net/trades/"
        adls_checkpoint_path = f"abfs://{bronze_container}@{storage_account_name}.dfs.core.windows.net/checkpoints/bronze/"
    
    return {
        "kafka_bootstrap_servers": kafka_bootstrap_servers,
        "kafka_topic": kafka_topic,
        "schema_path": schema_path,
        "storage_account_name": storage_account_name,
        "storage_account_key": storage_account_key,
        "adls_bronze_path": adls_bronze_path,
        "adls_checkpoint_path": adls_checkpoint_path,
        "use_local_fs": use_local_fs
    }
