# Hướng dẫn Code & Kiến thức cần học - Crypto Data Pipeline

## 🎯 Cấu trúc Dự án Gợi ý

```
Crypto_Project/
│
├── Implement/                          # 📚 Tài liệu hướng dẫn (đọc trước)
│   ├── 00_danh_gia_va_ke_hoach.md
│   ├── 01_huong_dan_code_va_kien_thuc.md  (file này)
│   ├── 02_hang_ket_noi_kafka.md         (sau khi code producer)
│   ├── 03_spark_medallion_architecture.md (sau khi code spark jobs)
│   └── 04_terraform_infra.md            (sau khi code terraform)
│
├── schemas/
│   └── trade_schema.avsc               # Avro Schema định nghĩa dữ liệu
│
├── producer/
│   ├── binance_producer.py             # Code producer - gửi dữ liệu vào Kafka
│   ├── requirements.txt                # Dependencies
│   └── Dockerfile
│
├── spark_jobs/
│   ├── bronze_job.py                   # Kafka → S3 (raw data)
│   ├── silver_job.py                   # S3 Bronze → S3 Silver (clean data)
│   ├── gold_job.py                     # S3 Silver → Azure Synapse / SQL (aggregated)
│   ├── spark_utils.py                  # Helper functions
│   ├── requirements.txt
│   └── Dockerfile
│
├── infrastructure/
│   ├── terraform/
│   │   ├── main.tf                     # Entry point
│   │   ├── variables.tf                # Variables định nghĩa
│   │   ├── outputs.tf                  # Outputs sau khi apply
│   │   ├── aws/
│   │   │   └── s3.tf                   # S3 bucket + IAM
│   │   └── azure/
│   │       └── mssql.tf                # SQL Database + Service Principal
│   └── k8s/                            # Kubernetes manifests (viết sau)
│
├── tests/
│   ├── test_producer.py
│   ├── test_spark_jobs.py
│   └── conftest.py
│
├── docker-compose.yml                 # Local Kafka, MinIO, Schema Registry
├── .gitignore
└── README.md
```

---

## 📖 Phần 1: Chuẩn bị & Kiến thức Nền tảng

### 1.1 - Khái niệm: **Avro - Binary Serialization Format**

**Vấn đề**: Tại sao cần Avro thay vì JSON?
- JSON: Text-based, to file → chậm, tốn bandwidth
- Avro: Binary-based, nén tốt → nhanh, tiết kiệm

**Cách hoạt động**:
```
Python dict → fastavro library → Binary Avro → gửi Kafka/S3
                (encode)                      (compact)

Kafka/S3 → fastavro library → Python dict
(Avro binary)  (decode)
```

**Schema**: Định nghĩa cấu trúc dữ liệu trước
```json
{
  "type": "record",
  "name": "BinanceTrade",
  "fields": [
    {"name": "symbol", "type": "string"},     // VD: "BTCUSDT"
    {"name": "price", "type": "double"},      // Giá giao dịch
    {"name": "quantity", "type": "double"},   // Khối lượng
    {"name": "trade_time", "type": "long"}    // Epoch milliseconds
  ]
}
```

**Học thêm**:
- Avro docs: https://avro.apache.org/docs/current/
- Type system: record, field, primitive types (string, int, long, double, boolean)

---

### 1.2 - Khái niệm: **Kafka - Message Broker**

**Mục đích**: Buffer dữ liệu thời gian thực giữa Producer và Consumer

```
Binance WebSocket Data
    ↓ (từng message)
Producer → writes → Kafka Topic (topic: "crypto-trades")
    ↓ (queue, durable)
Consumer (Spark) → reads → process data
```

**Khái niệm chính**:
- **Topic**: Tên "kênh" dữ liệu (VD: "crypto-trades")
- **Partition**: Chia topic thành nhiều phần, song parallel xử lý
- **Offset**: Vị trí message trong partition (VD: msg#1, msg#2, ...)
- **Consumer Group**: Nhóm consumer chia sẻ việc đọc

**Ví dụ workflow**:
```
Topic: crypto-trades
├── Partition 0: msg1(BTC), msg3(BTC), msg5(BTC)  ← Consumer1
├── Partition 1: msg2(ETH), msg4(ETH), msg6(ETH)  ← Consumer2
└── Partition 2: msg7(SOL), msg8(SOL)             ← Consumer3
```

**Học thêm**:
- Kafka conceptual architecture
- Producer/Consumer API
- Exactly-once delivery guarantee

---

### 1.3 - Khái niệm: **Apache Spark - Distributed Processing Engine**

**Vấn đề**: Xử lý gigabyte/terabyte dữ liệu trong vài giây

**Giải pháp**: Chia dữ liệu thành partition, xử lý song parallel trên nhiều máy

```
Big Data (1TB)
    ↓
Partition 1 (100GB) → Node 1
Partition 2 (100GB) → Node 2
...
Partition 10 (100GB) → Node 10
    ↓ (xử lý song parallel)
Results merge
```

**Spark RDD vs DataFrame vs Structured Streaming**:

| Tên | Tính chất | Dùng khi nào |
|-----|----------|-------------|
| **RDD** | Low-level, raw data | Xử lý không có schema |
| **DataFrame** | SQL-like, has schema | Xử lý batch data có cấu trúc |
| **Structured Streaming** | Infinite dataframe, stream | Xử lý real-time data như stream vô hạn |

**Ví dụ code**:
```python
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("MyApp").getOrCreate()

# Đọc CSV batch
df_batch = spark.read.csv("s3://my-bucket/data.csv")

# Đọc Kafka stream (infinite)
df_stream = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka:9092") \
    .option("subscribe", "crypto-trades") \
    .load()

# Window aggregation (5 phút)
df_agg = df_stream \
    .groupBy(
        window(df_stream.timestamp, "5 minutes"),
        df_stream.symbol
    ) \
    .agg({
        "price": "max",
        "quantity": "sum"
    })

# Ghi ra Kafka / S3 / Azure Synapse / SQL
df_agg.writeStream \
    .format("parquet") \
    .option("path", "s3://my-bucket/output") \
    .option("checkpointLocation", "s3://my-bucket/checkpoint") \
    .start()
```

**Học thêm**:
- RDD vs DataFrame: https://spark.apache.org/docs/latest/rdd-programming-guide.html
- Structured Streaming: https://spark.apache.org/docs/latest/structured-streaming-programming-guide.html
- Windowing: `window()`, `watermark()`

---

### 1.4 - Khái niệm: **Medallion Architecture (Bronze → Silver → Gold)**

**Tên gọi khác**: Lakehouse Architecture (dùng ở Delta Lake)

**Mục đích**: Tách dữ liệu thành 3 layer với độ "tinh khiết" tăng dần

```
┌─────────────────────────────────────────────┐
│              DATA SOURCES                   │
│    (Binance WebSocket → Kafka)              │
└────────────────────┬────────────────────────┘
                     ↓
        ┌────────────────────────┐
        │    BRONZE LAYER        │
        │  (Raw, unprocessed)    │
        │   Format: Avro/JSON    │
        │  Retention: 1+ years   │
        │   Partition: date/hour │
        └──────────┬─────────────┘
                   ↓
        ┌────────────────────────┐
        │    SILVER LAYER        │
        │  (Cleaned, deduplicated)
        │  Format: Delta/Parquet │
        │  Data quality checks   │
        │   Partition: symbol    │
        └──────────┬─────────────┘
                   ↓
        ┌────────────────────────┐
        │     GOLD LAYER         │
        │  (Aggregated, indexed) │
        │ Format: Columnar DB    │
        │(Synapse/SQL/Snowflake) │
        │   Ready for BI tools   │
        └────────────────────────┘
                   ↓
        ┌────────────────────────┐
        │   BI DASHBOARDS        │
        │      (Power BI)        │
        └────────────────────────┘
```

**Chi tiết từng layer**:

#### Bronze Layer
- **Input**: Raw data từ Kafka (Avro encoded)
- **Transformation**: KHÔNG có, chỉ ghi trực tiếp
- **Output**: S3 dạng Avro file, partition theo date/hour
- **Mục đích**: Lưu trữ source data nguyên bản để audit/replay

```
s3://crypto-lake/bronze/
├── symbol=BTCUSDT/
│   ├── date=2024-01-15/
│   │   ├── hour=10/part-1.avro
│   │   ├── hour=11/part-2.avro
│   └── date=2024-01-16/
└── symbol=ETHUSDT/
    ├── date=2024-01-15/
    │   ├── hour=10/part-3.avro
```

#### Silver Layer
- **Input**: Avro files từ Bronze S3
- **Transformation**: 
  - Deserialize Avro → DataFrame
  - Cast types: price/quantity → double
  - Timestamp: epoch ms → datetime
  - Filter: lọc bỏ records bị lỗi (null, price <= 0)
  - Deduplicate: xóa duplicate trade IDs
- **Output**: S3 dạng Delta Lake format, partition theo symbol

```
s3://crypto-lake/silver/
├── symbol=BTCUSDT/
│   ├── _delta_log/
│   │   ├── 00000000.json    (transaction log)
│   │   └── 00000001.json
│   ├── part-001.parquet
│   ├── part-002.parquet
└── symbol=ETHUSDT/
```

#### Gold Layer
- **Input**: Delta Lake files từ Silver S3
- **Transformation**:
  - Window aggregation: 1-min, 5-min windows
  - OHLCV: Open, High, Low, Close, Volume
  - Moving Average: MA7, MA20
  - Watermark: xử lý late data (đến 10 phút sau)
- **Output**: Azure Synapse / Azure SQL tables (ohlcv_1m, ohlcv_5m)

```
Azure SQL Database: crypto_gold
├── ohlcv_1m
│   ├── timestamp
│   ├── symbol
│   ├── open, high, low, close
│   ├── volume
│   ├── ma7, ma20
│   └── created_at
├── ohlcv_5m
│   └── (tương tự)
```

**Học thêm**:
- Delta Lake: https://delta.io/learn/getting-started/
- Partition strategies: date-based vs symbol-based
- Late data handling with watermark

---

## 📝 Phần 2: Viết Code - Chi tiết từng file

### 2.1 - Schema Definition (schemas/trade_schema.avsc)

**Cần học**: JSON Schema, Avro type system

**File này định nghĩa**:
- Tên fields dữ liệu từ Binance
- Kiểu dữ liệu (string, double, long, boolean)
- Default values
- Docs/comments

```avsc
{
  "type": "record",
  "name": "BinanceTrade",
  "namespace": "com.crypto.binance",
  "doc": "Real-time trade data from Binance WebSocket",
  "fields": [
    {
      "name": "symbol",
      "type": "string",
      "doc": "Trading pair, e.g., BTCUSDT"
    },
    {
      "name": "price",
      "type": "double",
      "doc": "Trade price"
    },
    {
      "name": "quantity",
      "type": "double",
      "doc": "Trade quantity"
    },
    {
      "name": "trade_time",
      "type": "long",
      "doc": "Trade timestamp in milliseconds (epoch)"
    },
    {
      "name": "is_buyer_maker",
      "type": "boolean",
      "doc": "True if buyer is market maker"
    },
    {
      "name": "trade_id",
      "type": "long",
      "doc": "Unique trade ID for deduplication"
    }
  ]
}
```

---

### 2.2 - Producer (producer/binance_producer.py)

**Cần học**:
- Async Python (asyncio, websockets)
- Kafka Producer API
- Schema Registry client
- Avro serialization
- Error handling & reconnection

**Logic**:
1. Kết nối WebSocket của Binance
2. Nhận message (JSON)
3. Transform JSON → Python dict theo schema
4. Serialize dict → Avro bytes
5. Gửi bytes vào Kafka topic

**Mã giả**:
```python
import asyncio
import websockets
import json
from kafka import KafkaProducer
from confluent_kafka import avro
from confluent_kafka.avro import AvroProducer

class BinanceProducer:
    def __init__(self, kafka_broker, schema_registry_url):
        # Load Avro schema từ file
        self.schema = load_schema_from_registry(schema_registry_url)
        # Tạo Kafka producer với serializer Avro
        self.producer = AvroProducer(...)
    
    async def fetch_and_send(self):
        url = "wss://stream.binance.com:9443/ws/..."
        async with websockets.connect(url) as ws:
            while True:
                # Nhận message từ WebSocket
                msg = await ws.recv()
                data = json.loads(msg)
                
                # Transform: map Binance fields → schema fields
                transformed = {
                    'symbol': data['s'],
                    'price': float(data['p']),
                    'quantity': float(data['q']),
                    'trade_time': data['T'],
                    'is_buyer_maker': data['m'],
                    'trade_id': data['a']
                }
                
                # Gửi vào Kafka (tự động Avro-encode)
                self.producer.produce(
                    topic='crypto-trades',
                    value=transformed,
                    key=data['s']  # key = symbol, để partition theo coin
                )
                
                # Flush mỗi N messages để đảm bảo gửi đi
                self.producer.flush()

# Main
producer = BinanceProducer("kafka:9092", "http://schema-registry:8081")
asyncio.run(producer.fetch_and_send())
```

**Thách thức**:
- Reconnect khi WebSocket bị đóng (exponential backoff)
- Xử lý Kafka producer errors
- Rate limiting (Binance có limit request)
- Monitoring: log số message/giây

**Học thêm**:
- asyncio docs: https://docs.python.org/3/library/asyncio.html
- websockets: https://websockets.readthedocs.io/
- Kafka Producer: https://kafka-python.readthedocs.io/

---

### 2.3 - Bronze Job (spark_jobs/bronze_job.py)

**Cần học**:
- Spark Structured Streaming (readStream → writeStream)
- Kafka source connector
- Avro deserialization với schema registry
- Checkpointing (để resume)
- Partition strategy

**Logic**:
1. Tạo SparkSession
2. readStream từ Kafka topic "crypto-trades"
3. Deserialize Avro → DataFrame
4. Thêm metadata: processing_time, date, hour partition
5. writeStream → S3 (Avro/Parquet format)

**Mã giả**:
```python
from pyspark.sql import SparkSession
from pyspark.sql.functions import *

spark = SparkSession.builder \
    .appName("BronzeJob") \
    .getOrCreate()

# Cấu hình S3 access (AWS credentials)
spark.sparkContext._jsc.hadoopConfiguration().set(
    "fs.s3a.access.key", "xxx"
)

# Read từ Kafka
df_stream = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka:9092") \
    .option("subscribe", "crypto-trades") \
    .option("startingOffsets", "latest") \
    .load()

# Deserialize Avro
from confluent_kafka import avro
schema = load_schema("schemas/trade_schema.avsc")
df_decoded = df_stream.select(
    from_avro(col("value"), schema.to_json()).alias("data")
).select("data.*")

# Thêm metadata
df_with_metadata = df_decoded \
    .withColumn("processing_time", current_timestamp()) \
    .withColumn("date", to_date(from_unixtime(col("trade_time")/1000))) \
    .withColumn("hour", hour(from_unixtime(col("trade_time")/1000)))

# Write stream → S3
df_with_metadata.writeStream \
    .format("parquet") \
    .option("path", "s3a://crypto-lake/bronze") \
    .option("checkpointLocation", "s3a://crypto-lake/_checkpoints/bronze") \
    .partitionBy("date", "hour") \
    .mode("append") \
    .start() \
    .awaitTermination()
```

**Khó khăn**:
- Schema evolution: nếu Binance thêm field mới thì sao?
- Exactly-once guarantee: đảm bảo không duplicate
- Backpressure: Kafka quá nhanh, Spark không kịp

**Học thêm**:
- Spark Kafka integration: https://spark.apache.org/docs/latest/structured-streaming-kafka-integration.html
- Checkpointing: https://spark.apache.org/docs/latest/structured-streaming-programming-guide.html#starting-streaming-queries
- from_avro: https://spark.apache.org/docs/latest/sql-data-sources-avro.html

---

### 2.4 - Silver Job (spark_jobs/silver_job.py)

**Cần học**:
- Spark batch processing (read → transform → write)
- Type casting (cast)
- Null handling (dropna, fillna)
- Deduplication (dropDuplicates)
- Delta Lake format

**Logic**:
1. Đọc Avro files từ S3 Bronze
2. Cast types: price, quantity → DoubleType
3. Timestamp conversion: epoch ms → TimestampType
4. Filter: remove nulls, price > 0
5. Deduplicate: theo trade_id
6. Write → S3 Silver dạng Delta Lake

**Mã giả**:
```python
from pyspark.sql import SparkSession
from pyspark.sql.types import *
from pyspark.sql.functions import *

spark = SparkSession.builder.appName("SilverJob").getOrCreate()

# Read Bronze Avro
df_bronze = spark.read \
    .format("avro") \
    .load("s3a://crypto-lake/bronze/date=2024-01-15/hour=10/")

# Type casting
df_typed = df_bronze \
    .withColumn("price", col("price").cast(DoubleType())) \
    .withColumn("quantity", col("quantity").cast(DoubleType())) \
    .withColumn("trade_time", 
                from_unixtime(col("trade_time")/1000).cast(TimestampType()))

# Data quality checks
df_clean = df_typed \
    .filter(col("price").isNotNull()) \
    .filter(col("price") > 0) \
    .filter(col("quantity").isNotNull()) \
    .filter(col("quantity") > 0) \
    .filter(col("symbol").isNotNull())

# Deduplication
df_dedup = df_clean.dropDuplicates(["trade_id"])

# Write to Delta Lake
df_dedup.write \
    .format("delta") \
    .mode("append") \
    .partitionBy("symbol") \
    .save("s3a://crypto-lake/silver/")
```

**Khó khăn**:
- Schema mismatch: Bronze có field A, nhưng bạn cần field B
- Partition pruning: nếu data 1 năm, đọc toàn bộ sẽ chậm

**Học thêm**:
- Delta Lake write modes: append, overwrite, ignore, error
- Partitioning strategy: date vs symbol
- Cost optimization: phân vùng để query nhanh

---

### 2.5 - Gold Job (spark_jobs/gold_job.py)

**Cần học**:
- Spark Structured Streaming (advanced)
- Window aggregation: window(), tumbling/sliding
- Watermark: xử lý late arrival data
- Azure SQL/Synapse Spark connector
- Aggregation functions: max, min, avg, sum

**Logic**:
1. readStream từ S3 Silver (checkpoint từ Bronze)
2. Window: 1-min, 5-min tumbling windows
3. Aggregate: OHLCV (Open=first price, High=max, Low=min, Close=last, Volume=sum qty)
4. Moving Average: MA7, MA20
5. Watermark: chấp nhận late data tới 10 phút
6. writeStream → Azure Synapse / SQL

**Mã giả**:
```python
from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *

spark = SparkSession.builder \
    .appName("GoldJob") \
    .config("spark.databricks.spark.sql.parquet.fieldindex", "true") \
    .getOrCreate()

# Read Silver Delta Lake
df_silver = spark.readStream \
    .format("delta") \
    .load("s3a://crypto-lake/silver/")

# Watermark: chấp nhận dữ liệu chậm tới 10 phút
df_watermarked = df_silver \
    .withWatermark("trade_time", "10 minutes")

# Window aggregation (1 phút)
df_ohlcv_1m = df_watermarked \
    .groupBy(
        window(col("trade_time"), "1 minute"),
        col("symbol")
    ) \
    .agg(
        first(col("price")).alias("open"),
        max(col("price")).alias("high"),
        min(col("price")).alias("low"),
        last(col("price")).alias("close"),
        sum(col("quantity")).alias("volume"),
        count("*").alias("trade_count")
    ) \
    .withColumn("window_start", col("window.start")) \
    .withColumn("window_end", col("window.end")) \
    .drop("window")

# Write to Azure Synapse / SQL
df_ohlcv_1m.writeStream \
    .format("sqlserver") \
    .option("url", "jdbc:sqlserver://<server>.database.windows.net:1433;database=crypto_gold") \
    .option("dbtable", "ohlcv_1m") \
    .option("checkpointLocation", "abfss://<container>@<storage>.dfs.core.windows.net/_checkpoints/gold_1m") \
    .mode("append") \
    .start()
```

**Khó khăn**:
- Late arrival data: data đến sau 10 phút
- Stateful aggregation: cần lưu history để tính MA
- Azure SQL Database quota: giới hạn kết nối/giây
- Cost: chi phí Azure SQL / Synapse

**Học thêm**:
- Structured Streaming windows: https://spark.apache.org/docs/latest/structured-streaming-programming-guide.html#window-operations-on-event-time
- Watermarking: https://spark.apache.org/docs/latest/structured-streaming-programming-guide.html#handling-event-time-statistics-and-late-data
- Azure SQL connector: https://github.com/microsoft/sql-spark-connector

---

## 📊 Phần 3: Cấu hình & Dependencies

### 3.1 - requirements.txt (Producer)

```txt
# Producer requirements
websocket-client==12.0
kafka-python==2.0.2
fastavro==1.8.2
confluent-kafka==2.3.0
python-dotenv==1.0.0
requests==2.31.0
```

**Giải thích**:
- `websocket-client`: kết nối WebSocket Binance
- `kafka-python`: Kafka producer/consumer
- `fastavro`: serialization/deserialization Avro
- `confluent-kafka`: native Kafka driver (nhanh hơn kafka-python)
- `python-dotenv`: load environment variables từ .env file

---

### 3.2 - requirements.txt (Spark Jobs)

```txt
# Spark (installed with pyspark)
pyspark==3.5.0

# Connectors (có thể install riêng hoặc qua spark-submit)
# spark-mssql-connector (tải trực tiếp JAR khi run)
delta-spark==3.0.0

# Utilities
python-dotenv==1.0.0
```

**Lưu ý**: JARs cho Kafka, S3, Azure Synapse/SQL được cấu hình ở spark-submit command, không pip install

---

## 🔧 Phần 4: Setup Local Development

### 4.1 - Chuẩn bị môi trường

```bash
# 1. Clone/setup project
cd c:\Crypto_Project

# 2. Tạo virtual environment
python -m venv venv
source venv/Scripts/activate  # Windows: venv\Scripts\activate

# 3. Cài producer dependencies
cd producer
pip install -r requirements.txt

# 4. Cài spark + tools
pip install pyspark==3.5.0
pip install java  # hoặc tải JDK từ adoptium.net

# 5. Download Spark locally (optional, cho development)
# https://spark.apache.org/downloads.html
```

### 4.2 - Start Kafka locally

```bash
cd c:\Crypto_Project

# Start services
docker-compose up -d

# Kiểm tra Kafka hoạt động
docker exec kafka kafka-topics.sh \
  --bootstrap-server kafka:9092 \
  --list

# Create topic (nếu auto.create.topics.enable=false)
docker exec kafka kafka-topics.sh \
  --bootstrap-server kafka:9092 \
  --create \
  --topic crypto-trades \
  --partitions 3 \
  --replication-factor 1
```

---

## 🎓 Học thêm - Tài liệu & Link Hữu ích

### Kafka
- Confluent docs: https://docs.confluent.io/
- Avro schema: https://avro.apache.org/docs/current/
- Schema Registry: https://docs.confluent.io/platform/current/schema-registry/

### PySpark
- Official docs: https://spark.apache.org/docs/latest/
- PySpark API: https://spark.apache.org/docs/latest/api/python/
- Structured Streaming: https://spark.apache.org/docs/latest/structured-streaming-programming-guide.html

### Data Engineering Concepts
- Medallion Architecture: https://www.databricks.com/blog/2020/02/28/the-house-of-data.html
- Delta Lake: https://delta.io/
- Real-time data pipelines: https://www.oreilly.com/library/view/designing-data-intensive-applications/9781491903063/

### Cloud
- AWS S3: https://docs.aws.amazon.com/s3/
- Azure Synapse: https://learn.microsoft.com/en-us/azure/synapse-analytics/
- Terraform: https://www.terraform.io/docs

---

## 📋 Checklist - Thứ tự viết code

- [ ] **Bước 1**: Tạo `schemas/trade_schema.avsc`
- [ ] **Bước 2**: Viết `producer/binance_producer.py`
- [ ] **Bước 3**: Viết `producer/requirements.txt` + `Dockerfile`
- [ ] **Bước 4**: Test producer với `docker-compose up` (chạy producer, capture 10 messages)
- [ ] **Bước 5**: Viết `spark_jobs/bronze_job.py`
- [ ] **Bước 6**: Viết `spark_jobs/silver_job.py`
- [ ] **Bước 7**: Viết `spark_jobs/gold_job.py`
- [ ] **Bước 8**: Test Spark jobs local (spark-submit)
- [ ] **Bước 9**: Viết Terraform (AWS S3 + Azure Synapse / SQL)
- [ ] **Bước 10**: Viết Dockerfiles + K8s manifests
- [ ] **Bước 11**: Viết GitHub Actions CI/CD

---

**Sẵn sàng bắt đầu?** Bước tiếp theo: tạo schema file (`schemas/trade_schema.avsc`)
