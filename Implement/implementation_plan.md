# Architectural Overhaul Plan: Crypto Data Pipeline

Bạn đã nhận ra vấn đề và đồng ý thay đổi. Tốt. Là một Kỹ sư, bạn phải biết khi nào kiến trúc của mình là "rác" và cần đập đi xây lại. 

Dưới đây là bản thiết kế kiến trúc lại (Architecture Revamp) mà bạn **phải** tuân theo nếu muốn dự án này thực sự chạy được trên production mà không đốt tiền của công ty.

## User Review Required

> [!WARNING]
> **Quyết định Nền tảng Cloud (Cloud Vendor Lock-in vs. Multi-Cloud)**
> Việc di chuyển dữ liệu liên tục từ AWS sang Azure sẽ sinh ra chi phí Egress khổng lồ. Chúng ta phải chọn **MỘT** hệ sinh thái Cloud duy nhất cho toàn bộ data pipeline để tối ưu chi phí và băng thông. 
> 
> **Lựa chọn của tôi (Đề xuất): Chuyển toàn bộ sang Azure.**
> - Bronze & Silver Storage: **Azure Data Lake Storage Gen2 (ADLS Gen2)** (thay thế cho AWS S3).
> - Gold Layer: **Azure Synapse Analytics**.
> 
> Nếu bạn khăng khăng muốn dùng AWS, bạn sẽ phải thay Azure Synapse bằng Amazon Redshift hoặc AWS Athena. Bạn chọn hướng nào?

## Open Questions

> [!IMPORTANT]
> 1. Bạn sẽ chọn **Azure end-to-end** hay **AWS end-to-end**? (Trả lời để tôi cập nhật lại Terraform và code config).
> 2. Về Local Testing: Bạn có chấp nhận việc tài khoản Azure Dev phải được cấp (Free Tier) để test trực tiếp Synapse Connector thay vì dùng Postgres fake ở local không?

## Proposed Changes

Dưới đây là các thay đổi bắt buộc phải thực hiện trong mã nguồn và tài liệu của dự án.

### 1. Đồng nhất Cloud Provider (Xóa bỏ AWS S3)

Toàn bộ các tham chiếu đến AWS S3 phải bị loại bỏ và thay bằng Azure Data Lake Storage Gen2 (ADLS Gen2) nếu chúng ta chọn Azure.

#### [MODIFY] `README.md`
- Xóa các phần nói về AWS S3.
- Cập nhật kiến trúc thành: Kafka -> ADLS Gen2 (Bronze) -> ADLS Gen2 (Silver) -> Synapse (Gold).

#### [MODIFY] `Implement/02_cau_truc_project_theo_phase.md`
- Cập nhật lại Phase 6 (Terraform): Xóa thư mục `aws/`, chỉ giữ lại thư mục `azure/` và thêm module tạo Storage Account (ADLS Gen2).
- Cập nhật Phase 2 & 3: Thay đổi connector từ `hadoop-aws` sang `hadoop-azure` (abfs://).

### 2. Sửa lỗi "Streaming-Batch Sandwich" (End-to-End Streaming)

Dữ liệu thời gian thực không thể bị chặn lại bởi một batch job. Phase 3 (Silver) phải là một **Streaming Job**.

#### [MODIFY] `spark_jobs/silver/silver_job.py`
- Chuyển từ `spark.read` sang `spark.readStream`.
- Cấu hình trigger interval (ví dụ: `ProcessingTime='1 minute'`) để đọc dữ liệu từ Bronze liên tục và ghi vào Delta Lake Silver liên tục thông qua `writeStream`.

### 3. Loại bỏ OOP rườm rà (Functional PySpark)

PySpark DataFrame API là functional. Đừng cố đấm ăn xôi nhét OOP vào đây.

#### [MODIFY] `reports/2026-07-10.md`
- Hủy bỏ kế hoạch xây dựng `BaseSparkJob`. 
- Thay vào đó, tạo một file `transformations.py` chứa các pure functions (ví dụ: `def clean_prices(df: DataFrame) -> DataFrame:`) để dễ dàng viết Unit Test độc lập.

## Verification Plan

### Automated Tests
- Unit Test cho các pure functions trong `transformations.py` bằng `pytest`. Các hàm này nhận DataFrame mock (nhỏ) và trả về DataFrame.

### Manual Verification
- Chạy toàn bộ pipeline trên local (với MinIO giả lập ADLS Gen2 nếu cần) để đảm bảo dữ liệu chạy xuyên suốt từ Kafka -> Bronze -> Silver -> Gold mà không bị dừng lại ở Batch.
- Triển khai Terraform lên tài khoản Azure (Dev environment) và kiểm tra dữ liệu thực tế chảy vào bảng của Synapse Analytics.
