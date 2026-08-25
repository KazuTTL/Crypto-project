import os
import logging
from dotenv import load_dotenv

logger = logging.getLogger("gold_config")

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
        logger.info(f"Đang tải cấu hình .env từ: {path}")
        load_dotenv(path)
        break
else:
    logger.info("Không tìm thấy file .env, tải từ môi trường mặc định.")
    load_dotenv()

def get_gold_config():
    """
    Trả về cấu hình cho job PySpark Gold Layer (hỗ trợ local testing)
    """
    storage_account_name = os.getenv("AZURE_STORAGE_ACCOUNT_NAME", "cryptodata2026")
    storage_account_key = os.getenv("AZURE_STORAGE_ACCOUNT_KEY")
    silver_container = os.getenv("AZURE_SILVER_CONTAINER", "silver")
    gold_container = os.getenv("AZURE_GOLD_CONTAINER", "gold")
    
    # Toggle cho việc chạy local
    use_local_fs = os.getenv("USE_LOCAL_FS", "true").lower() == "true"
    
    if use_local_fs:
        local_lakehouse_dir = os.path.join(root_dir, "local_lakehouse")
        adls_silver_path = os.path.join(local_lakehouse_dir, "silver", "trades_delta")
        adls_gold_1m_path = os.path.join(local_lakehouse_dir, "gold", "ohlcv_1m")
        adls_gold_5m_path = os.path.join(local_lakehouse_dir, "gold", "ohlcv_5m")
        adls_checkpoint_path_1m = os.path.join(local_lakehouse_dir, "checkpoints", "gold_1m")
        adls_checkpoint_path_5m = os.path.join(local_lakehouse_dir, "checkpoints", "gold_5m")
        
        # Đảm bảo thư mục tồn tại
        os.makedirs(adls_gold_1m_path, exist_ok=True)
        os.makedirs(adls_gold_5m_path, exist_ok=True)
    else:
        # Path trên ADLS Gen2
        adls_silver_path = f"abfs://{silver_container}@{storage_account_name}.dfs.core.windows.net/trades_delta/"
        adls_gold_1m_path = f"abfs://{gold_container}@{storage_account_name}.dfs.core.windows.net/ohlcv_1m/"
        adls_gold_5m_path = f"abfs://{gold_container}@{storage_account_name}.dfs.core.windows.net/ohlcv_5m/"
        adls_checkpoint_path_1m = f"abfs://{gold_container}@{storage_account_name}.dfs.core.windows.net/checkpoints/gold_1m/"
        adls_checkpoint_path_5m = f"abfs://{gold_container}@{storage_account_name}.dfs.core.windows.net/checkpoints/gold_5m/"
        
    return {
        "storage_account_name": storage_account_name,
        "storage_account_key": storage_account_key,
        "adls_silver_path": adls_silver_path.replace("\\", "/"),
        "adls_gold_1m_path": adls_gold_1m_path.replace("\\", "/"),
        "adls_gold_5m_path": adls_gold_5m_path.replace("\\", "/"),
        "adls_checkpoint_path_1m": adls_checkpoint_path_1m.replace("\\", "/"),
        "adls_checkpoint_path_5m": adls_checkpoint_path_5m.replace("\\", "/"),
        "use_local_fs": use_local_fs
    }
