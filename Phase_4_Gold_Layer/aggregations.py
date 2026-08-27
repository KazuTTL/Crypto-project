import logging
from pyspark.sql.functions import col, window, min, max, sum, count, struct

logger = logging.getLogger("gold_aggregations")

def compute_ohlcv(df, window_duration="1 minute"):
    """
    Tính toán nến OHLCV (Open, High, Low, Close, Volume)
    
    Args:
        df: DataFrame chứa luồng dữ liệu Silver (có cột trade_timestamp, symbol, price, quantity)
        window_duration: Khoảng thời gian cho mỗi cây nến (vd: "1 minute", "5 minutes")
        
    Returns:
        DataFrame kết quả aggregated
    """
    logger.info(f"Đang thực hiện gom nhóm nến OHLCV với chu kỳ window_duration: {window_duration}")
    
    # Gom nhóm theo thời gian và symbol
    # Thêm watermark để xử lý dữ liệu trễ (late data)
    if df.isStreaming:
        df = df.withWatermark("trade_timestamp", "10 minutes")
        
    windowed_df = df.groupBy(
        window(col("trade_timestamp"), window_duration),
        col("symbol")
    )
        
    # Tính toán các chỉ số OHLCV
    ohlcv_df = windowed_df.agg(
        # Open: giá trị price của thời điểm trade_timestamp nhỏ nhất trong window
        min(struct("trade_timestamp", "price")).getField("price").alias("open"),
        
        # High: giá trị cao nhất
        max("price").alias("high"),
        
        # Low: giá trị thấp nhất
        min("price").alias("low"),
        
        # Close: giá trị price của thời điểm trade_timestamp lớn nhất trong window
        max(struct("trade_timestamp", "price")).getField("price").alias("close"),
        
        # Volume: tổng số lượng giao dịch
        sum("quantity").alias("volume"),
        
        # Count: số lượng trade
        count("price").alias("trade_count")
    )
    
    # Làm phẳng cột window để dễ truy vấn trên Synapse
    flattened_df = ohlcv_df \
        .withColumn("window_start", col("window.start")) \
        .withColumn("window_end", col("window.end")) \
        .drop("window")
        
    return flattened_df
