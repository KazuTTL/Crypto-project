# Kế hoạch triển khai Phase 3: Silver Layer - Data Cleaning

Nhằm chuyển tiếp dữ liệu từ dạng thô (**Bronze Layer - Parquet on S3**) sang dạng sạch và tối ưu truy vấn (**Silver Layer - Delta Lake on S3**), chúng ta cần xây dựng Job PySpark thực hiện: làm sạch dữ liệu, chuẩn hóa kiểu dữ liệu, lọc bỏ bản ghi lỗi, loại bỏ dữ liệu trùng lặp và ghi lưu trữ dạng Delta Table.

## User Review Required

> [!IMPORTANT]
> **Định dạng đầu ra**: Tầng Bronze ghi dữ liệu dưới dạng **Parquet** (đã được phân vùng theo ngày/giờ). Tầng Silver sẽ đọc các file Parquet này, làm sạch dữ liệu và ghi xuống S3 dưới dạng **Delta Table** phân vùng theo `symbol`.
>
> **Phiên bản Delta Lake**: Tương thích với Spark 3.5.0 là Delta Lake `3.1.0` (gói Maven: `io.delta:delta-spark_2.12:3.1.0`). Spark Session cần được cấu hình thêm Extensions và Catalog của Delta Lake.

## Proposed Changes

Chúng ta sẽ tạo thư mục mới `Phase_3_Silver_Layer` chứa các file cấu hình và job xử lý tương tự Phase 2.

---

### [Component] Phase 3: Silver Layer

#### [NEW] [silver_config.py](file:///c:/Crypto_Project/Phase_3_Silver_Layer/silver_config.py)
* Định nghĩa các cấu hình cho Silver Job:
  * Đường dẫn đọc Bronze: `s3a://<bucket_name>/bronze/`
  * Đường dẫn ghi Silver: `s3a://<bucket_name>/silver/`
  * Checkpoint path cho streaming/batch: `s3a://<bucket_name>/checkpoints/silver/`
  * Load cấu hình AWS credentials từ `.env`.

#### [NEW] [spark_utils.py](file:///c:/Crypto_Project/Phase_3_Silver_Layer/spark_utils.py)
* Hàm khởi tạo Spark Session hỗ trợ cả **Hadoop-AWS** (để tương tác S3) và **Delta Lake**:
  * Thêm package: `io.delta:delta-spark_2.12:3.1.0`
  * Cấu hình extension: `spark.sql.extensions = io.delta.sql.DeltaSparkSessionExtension`
  * Cấu hình catalog: `spark.sql.catalog.spark_catalog = org.apache.spark.sql.delta.catalog.DeltaCatalog`

#### [NEW] [silver_job.py](file:///c:/Crypto_Project/Phase_3_Silver_Layer/silver_job.py)
* Đọc dữ liệu Bronze Parquet.
* Thực hiện làm sạch dữ liệu (Data Cleaning):
  * Ép kiểu các cột `price` và `quantity` sang `DoubleType`.
  * Chuyển đổi epoch timestamp `trade_time` sang `TimestampType`.
  * Lọc dữ liệu lỗi: loại bỏ các dòng `null` ở các cột chính, lọc bỏ các dòng có `price <= 0` hoặc `quantity <= 0`.
  * Loại bỏ trùng lặp (Deduplication) dựa trên cột `trade_id`.
* Ghi dữ liệu sạch xuống S3 Silver dưới dạng **Delta Lake**, phân vùng theo `symbol`.

---

### [Component] Testing

#### [NEW] [test_silver_job.py](file:///c:/Crypto_Project/tests/unit/test_silver_job.py)
* Viết unit test cho các hàm transformation và data quality của Silver Job để đảm bảo tính đúng đắn của logic xử lý dữ liệu trước khi chạy thực tế.

## Verification Plan

### Automated Tests
* Chạy unit test của dự án bằng pytest:
  ```powershell
  pytest tests/unit/test_silver_job.py -v
  ```

### Manual Verification
* Chạy thử nghiệm Job Silver bằng Spark local để kiểm tra xem Delta Table được tạo ra thành công trên MinIO/S3 và có cấu trúc `_delta_log/` đúng chuẩn Delta Lake hay không.
