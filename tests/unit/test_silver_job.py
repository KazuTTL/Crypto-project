import sys
import os
import pytest

# Thiết lập đường dẫn python cho PySpark worker trên Windows
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, LongType, DoubleType

# Cấu hình đường dẫn để import silver_job
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '../../Phase_3_Silver_Layer')))
from silver_job import clean_and_transform_data, validate_data

@pytest.fixture(scope="session")
def spark():
    """Khởi tạo local Spark Session cho việc test"""
    return SparkSession.builder \
        .master("local[2]") \
        .appName("Test-Silver-Job") \
        .getOrCreate()

def test_clean_and_transform_data(spark):
    """Kiểm tra quá trình ép kiểu và tạo timestamp từ epoch"""
    schema = StructType([
        StructField("trade_id", LongType(), True),
        StructField("price", StringType(), True),
        StructField("quantity", StringType(), True),
        StructField("trade_time", LongType(), True)
    ])
    
    # trade_time 1704067200000 = 2024-01-01 00:00:00 UTC
    data = [(1, "50000.5", "1.2", 1704067200000)]
    df = spark.createDataFrame(data, schema)
    
    res_df = clean_and_transform_data(df)
    dtypes_dict = dict(res_df.dtypes)
    
    # Kiểm tra kiểu dữ liệu sau khi transform
    assert dtypes_dict["price"] == "double"
    assert dtypes_dict["quantity"] == "double"
    assert dtypes_dict["trade_timestamp"] == "timestamp"

def test_validate_data(spark):
    """Kiểm tra logic lọc dữ liệu (Data Quality)"""
    schema = StructType([
        StructField("trade_id", LongType(), True),
        StructField("symbol", StringType(), True),
        StructField("price", DoubleType(), True),
        StructField("quantity", DoubleType(), True)
    ])
    
    data = [
        (1, "BTCUSDT", 50000.0, 1.0),   # Hợp lệ
        (2, "BTCUSDT", -10.0, 1.0),     # Không hợp lệ: giá âm
        (3, "BTCUSDT", 50000.0, -1.0),  # Không hợp lệ: số lượng âm
        (4, None, 50000.0, 1.0),        # Không hợp lệ: symbol bị null
        (None, "BTCUSDT", 50000.0, 1.0) # Không hợp lệ: trade_id bị null
    ]
    
    df = spark.createDataFrame(data, schema)
    res_df = validate_data(df)
    
    # Đếm số lượng record hợp lệ và không hợp lệ
    valid_count = res_df.filter(res_df.is_valid == True).count()
    invalid_count = res_df.filter(res_df.is_valid == False).count()
    
    assert valid_count == 1
    assert invalid_count == 4
