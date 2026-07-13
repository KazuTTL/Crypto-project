# Kiến trúc Azure-Native: Data Pipeline Thời gian thực (Streaming End-to-End)

Tài liệu này định nghĩa kiến trúc mới mà bạn **phải** tuân theo. Quyết định chuyển toàn bộ sang Azure là một quyết định kỹ thuật đúng đắn. Nó giải quyết bài toán chi phí Egress khổng lồ từ việc chuyển dữ liệu chéo cloud, đồng thời việc chuyển đổi toàn bộ pipeline sang Streaming giúp hệ thống đạt chuẩn "Thời gian thực" (Real-time).

---

## 1. Tại sao kiến trúc cũ là "Rác"?

1. **Khóa cổ chai luồng dữ liệu (The Batch Bottleneck):** Ở thiết kế cũ, bạn dùng Streaming để đẩy dữ liệu vào Bronze, nhưng lại dùng Batch để xử lý Silver, sau đó lại dùng Streaming cho Gold. Dữ liệu Gold của bạn sẽ luôn bị trễ một khoảng thời gian bằng chu kỳ chạy của cái Batch Job ở Silver. Gọi đây là "Real-time" là tự lừa dối mình.
2. **Chi phí Egress ngu ngốc:** AWS charge tiền rất đắt khi luân chuyển dữ liệu ra khỏi mạng lưới của họ sang một cloud khác (như Azure Synapse). 
3. **OOP vô nghĩa trong PySpark:** Đừng wrap DataFrames trong class inheritance. PySpark là functional.

---

## 2. Thiết kế Kiến trúc Mới (Azure-Native + 100% Streaming)

### A. Công nghệ nền tảng (Tech Stack)
- **Ingestion:** Python WebSocket -> Apache Kafka (trên K8s).
- **Data Lake (Bronze & Silver):** **Azure Data Lake Storage Gen2 (ADLS Gen2)** thay vì AWS S3.
- **Data Warehouse (Gold):** Azure Synapse Analytics hoặc Azure SQL Database.
- **Processing:** PySpark **Structured Streaming** (100% các job đều là streaming).
- **Format:** Avro (từ Kafka) -> Parquet/Avro (Bronze) -> Delta Lake (Silver & Gold).

### B. Luồng dữ liệu (Data Flow)

#### Phase 1: Data Ingestion (Không đổi công nghệ, chỉ đổi tư duy)
- **Nhiệm vụ:** Lấy dữ liệu `@aggTrade` từ Binance WebSocket, serialize thành Avro và ném vào Kafka topic `crypto-trades`.
- **Yêu cầu kỹ thuật:** Kafka phải có retention policy hợp lý.

#### Phase 2: Bronze Layer (Raw Data - Streaming)
- **Nhiệm vụ:** Dump dữ liệu thô nhanh nhất có thể vào Storage.
- **Spark Job:** `readStream` từ Kafka -> `writeStream` thẳng vào **ADLS Gen2 (Bronze)** dưới định dạng Parquet (hoặc Avro).
- **Cấu trúc thư mục:** `abfs://bronze@<storage-account>.dfs.core.windows.net/trades/`

#### Phase 3: Silver Layer (Clean Data - Streaming)
- **Nhiệm vụ:** Làm sạch, ép kiểu, drop nulls, và khử trùng lặp (deduplication) trên luồng dữ liệu liên tục.
- **Spark Job:** `readStream` thư mục Bronze trên ADLS Gen2 -> áp dụng hàm `dropDuplicates()` với watermark -> `writeStream` vào **ADLS Gen2 (Silver)** dưới định dạng **Delta Lake**.
- **Cấu trúc thư mục:** `abfs://silver@<storage-account>.dfs.core.windows.net/trades_delta/`

#### Phase 4: Gold Layer (Business Aggregations - Streaming)
- **Nhiệm vụ:** Tính toán nến OHLCV (1 phút, 5 phút) và các đường Moving Average.
- **Spark Job:** `readStream` từ thư mục Delta ở Silver -> sử dụng `.withWatermark()` và `window()` để gom nhóm dữ liệu theo từng block 1 phút -> `writeStream` trực tiếp vào **Azure Synapse** (hoặc Azure SQL) bằng JDBC connector. Sử dụng `outputMode("update")`.

---

## 3. DevOps & Infrastructure

- **Terraform:** Chỉ sử dụng AzureRM provider. Viết scripts để tự động tạo:
  - Azure Resource Group.
  - Azure Storage Account (bật Hierarchical Namespace để thành ADLS Gen2).
  - Azure Synapse Workspace / Azure SQL Database.
  - Service Principal để cấp quyền cho Kubernetes truy cập ADLS và Synapse.
- **Thử nghiệm Local:** Bạn vẫn có thể dùng MinIO giả lập ADLS Gen2 và Postgres giả lập Synapse khi dev local, **nhưng** connector và logic stream phải hoàn toàn tương đồng. Bạn phải thiết kế code sao cho chỉ cần đổi URL và Credentials (qua biến môi trường `.env`) là chạy được thẳng lên Azure.

## 4. Coding Standard (Functional, Not OOP)

Chỉ có hai loại functions bạn nên viết cho Spark Jobs:
1. **Readers/Writers:** Hàm `read_stream_from_adls()` hay `write_stream_to_synapse()`.
2. **Pure Transformations:** Hàm nhận vào DataFrame, thao tác trên các cột, và trả ra DataFrame. Ví dụ: `clean_data(df: DataFrame) -> DataFrame`.
Khung chương trình chính sẽ chỉ là việc chain các hàm này lại với nhau. Không kế thừa class, không trạng thái nội bộ. DRY, KISS.
