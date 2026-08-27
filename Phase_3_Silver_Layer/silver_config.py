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
    storage_account_name = os.getenv("AZURE_STORAGE_ACCOUNT_NAME", "cryptodata2026")
    storage_account_key = os.getenv("AZURE_STORAGE_ACCOUNT_KEY")
    bronze_container = os.getenv("AZURE_BRONZE_CONTAINER", "bronze")
    silver_container = os.getenv("AZURE_SILVER_CONTAINER", "silver")
    
    use_local_fs = os.getenv("USE_LOCAL_FS", "true").lower() == "true"
    
    if use_local_fs:
        local_lakehouse_dir = os.path.join(root_dir, "local_lakehouse")
        adls_bronze_path = os.path.join(local_lakehouse_dir, "bronze", "trades").replace("\\", "/")
        adls_silver_path = os.path.join(local_lakehouse_dir, "silver", "trades_delta").replace("\\", "/")
        adls_dlq_path = os.path.join(local_lakehouse_dir, "silver", "dlq").replace("\\", "/")
        adls_checkpoint_path = os.path.join(local_lakehouse_dir, "checkpoints", "silver").replace("\\", "/")
        os.makedirs(adls_silver_path, exist_ok=True)
    else:
        adls_bronze_path = f"abfs://{bronze_container}@{storage_account_name}.dfs.core.windows.net/trades/"
        adls_silver_path = f"abfs://{silver_container}@{storage_account_name}.dfs.core.windows.net/trades_delta/"
        adls_dlq_path = f"abfs://{silver_container}@{storage_account_name}.dfs.core.windows.net/dlq/silver/"
        adls_checkpoint_path = f"abfs://{silver_container}@{storage_account_name}.dfs.core.windows.net/checkpoints/silver/"
    
    return {
        "storage_account_name": storage_account_name,
        "storage_account_key": storage_account_key,
        "adls_bronze_path": adls_bronze_path,
        "adls_silver_path": adls_silver_path,
        "adls_dlq_path": adls_dlq_path,
        "adls_checkpoint_path": adls_checkpoint_path,
        "use_local_fs": use_local_fs
    }
