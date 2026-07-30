import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, TimestampType
from datetime import datetime

import sys
import os

# Thiết lập đường dẫn python cho PySpark worker trên Windows
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), '../../Phase_4_Gold_Layer')))
from aggregations import compute_ohlcv

@pytest.fixture(scope="session")
def spark():
    """Tạo SparkSession local để test"""
    return SparkSession.builder \
        .appName("TestGoldLayer") \
        .master("local[2]") \
        .getOrCreate()

def test_compute_ohlcv(spark):
    """Kiểm tra logic tính toán OHLCV nến 1 phút"""
    
    # 1. Chuẩn bị dữ liệu mẫu (mock data)
    schema = StructType([
        StructField("trade_timestamp", TimestampType(), True),
        StructField("symbol", StringType(), True),
        StructField("price", DoubleType(), True),
        StructField("quantity", DoubleType(), True)
    ])
    
    data = [
        # Phút thứ 1 (10:00:00 - 10:00:59)
        (datetime(2024, 1, 1, 10, 0, 5), "BTC/USDT", 40000.0, 1.0), # Giao dịch đầu tiên -> Open
        (datetime(2024, 1, 1, 10, 0, 15), "BTC/USDT", 40100.0, 0.5), # Giá cao nhất -> High
        (datetime(2024, 1, 1, 10, 0, 30), "BTC/USDT", 39900.0, 2.0), # Giá thấp nhất -> Low
        (datetime(2024, 1, 1, 10, 0, 55), "BTC/USDT", 40050.0, 1.5), # Giao dịch cuối cùng -> Close
        
        # Phút thứ 2 (10:01:00 - 10:01:59) - Symbol khác
        (datetime(2024, 1, 1, 10, 1, 10), "ETH/USDT", 2000.0, 10.0),
        (datetime(2024, 1, 1, 10, 1, 20), "ETH/USDT", 2010.0, 5.0)
    ]
    
    df = spark.createDataFrame(data, schema)
    
    # 2. Thực thi hàm tính toán (Batch mode cho việc test)
    # Vì hàm được thiết kế cho stream có watermark, ta test logic agg
    # withWatermark vẫn hoạt động trên batch dataframe (được bỏ qua nhẹ hoặc xử lý bình thường)
    result_df = compute_ohlcv(df, window_duration="1 minute")
    
    # Sắp xếp và lấy kết quả
    results = result_df.orderBy("window_start", "symbol").collect()
    
    # 3. Kiểm tra (Assertions)
    assert len(results) == 2, "Nên có 2 dòng kết quả (1 cho BTC, 1 cho ETH)"
    
    # Kiểm tra BTC/USDT (Phút 10:00)
    btc_row = results[0]
    assert btc_row["symbol"] == "BTC/USDT"
    assert btc_row["open"] == 40000.0
    assert btc_row["high"] == 40100.0
    assert btc_row["low"] == 39900.0
    assert btc_row["close"] == 40050.0
    assert btc_row["volume"] == 5.0  # 1.0 + 0.5 + 2.0 + 1.5
    assert btc_row["trade_count"] == 4
    
    # Kiểm tra ETH/USDT (Phút 10:01)
    eth_row = results[1]
    assert eth_row["symbol"] == "ETH/USDT"
    assert eth_row["open"] == 2000.0
    assert eth_row["high"] == 2010.0
    assert eth_row["low"] == 2000.0
    assert eth_row["close"] == 2010.0
    assert eth_row["volume"] == 15.0
    assert eth_row["trade_count"] == 2
