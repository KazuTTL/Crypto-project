-- =====================================================================
-- DDL SETUP FOR AZURE SYNAPSE SERVERLESS SQL POOLS
-- Database name: crypto_gold
-- Reads Gold Delta Tables directly from Azure Data Lake Storage Gen2
-- =====================================================================

-- 1. Tạo Database ảo trong Synapse Serverless
-- Chạy lệnh này trước trong master database
-- CREATE DATABASE crypto_gold;
-- GO

-- USE crypto_gold;
-- GO

-- 2. Tạo View cho nến 1 phút từ Delta Lake trên ADLS Gen2
-- Thay thế 'cryptodata2026' bằng tên Storage Account thực tế của bạn
CREATE OR ALTER VIEW v_ohlcv_1m_raw AS
SELECT 
    window_start,
    window_end,
    symbol,
    open,
    high,
    low,
    close,
    volume,
    trade_count
FROM OPENROWSET(
    BULK 'https://cryptodata2026.dfs.core.windows.net/gold/ohlcv_1m/',
    FORMAT = 'DELTA'
) AS [result];
GO

-- 3. Tạo View tính toán chỉ số MA7 và MA20 cho nến 1 phút
CREATE OR ALTER VIEW v_ohlcv_1m_with_ma AS
SELECT 
    window_start,
    window_end,
    symbol,
    open,
    high,
    low,
    close,
    volume,
    trade_count,
    AVG(close) OVER (
        PARTITION BY symbol 
        ORDER BY window_start 
        ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
    ) AS ma7,
    AVG(close) OVER (
        PARTITION BY symbol 
        ORDER BY window_start 
        ROWS BETWEEN 19 PRECEDING AND CURRENT ROW
    ) AS ma20
FROM v_ohlcv_1m_raw;
GO


-- 4. Tạo View cho nến 5 phút từ Delta Lake trên ADLS Gen2
CREATE OR ALTER VIEW v_ohlcv_5m_raw AS
SELECT 
    window_start,
    window_end,
    symbol,
    open,
    high,
    low,
    close,
    volume,
    trade_count
FROM OPENROWSET(
    BULK 'https://cryptodata2026.dfs.core.windows.net/gold/ohlcv_5m/',
    FORMAT = 'DELTA'
) AS [result];
GO

-- 5. Tạo View tính toán chỉ số MA7 và MA20 cho nến 5 phút
CREATE OR ALTER VIEW v_ohlcv_5m_with_ma AS
SELECT 
    window_start,
    window_end,
    symbol,
    open,
    high,
    low,
    close,
    volume,
    trade_count,
    AVG(close) OVER (
        PARTITION BY symbol 
        ORDER BY window_start 
        ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
    ) AS ma7,
    AVG(close) OVER (
        PARTITION BY symbol 
        ORDER BY window_start 
        ROWS BETWEEN 19 PRECEDING AND CURRENT ROW
    ) AS ma20
FROM v_ohlcv_5m_raw;
GO
