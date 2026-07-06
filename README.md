# Kế hoạch phát triển: Đường dẫn dữ liệu Crypto thời gian thực và Cloud Lakehouse

Đây là bản mô tả chi tiết, kiến trúc, công nghệ và các bước thực hiện cho dự án xây dựng đường dẫn dữ liệu giao dịch Crypto thời gian thực. Dự án này kế thừa và nâng cấp toàn bộ tiêu chuẩn DevOps, Cloud Infrastructure (IaC) và Kế hoạch điều phối (Orchestration) từ dự án gốc để đưa vào kiến trúc Multi-Cloud hiện đại (AWS S3 + Azure Synapse Analytics / Azure SQL Database + Power BI).

---

## 1. Mục tiêu dự án

* Xây dựng luồng dữ liệu (data pipeline) thu thập dữ liệu giao dịch thời gian thực của các đồng Crypto phổ biến từ sàn Binance qua WebSocket.
* Làm sạch và xử lý dữ liệu bằng PySpark (Spark Structured Streaming).
* Lưu trữ dữ liệu thô và dữ liệu sạch trên Cloud Object Storage (**AWS S3**).
* Lưu trữ dữ liệu tổng hợp (Gold) vào Cloud Data Warehouse (**Azure Synapse Analytics** hoặc **Azure SQL Database**) làm Serving Layer phục vụ truy vấn tốc độ cao.
* Trực quan hóa dữ liệu qua công cụ BI doanh nghiệp (**Power BI**).
* Tự động hóa và quản lý toàn bộ tài nguyên hạ tầng bằng **Terraform** và điều phối container bằng **Kubernetes**.

---

## 2. Công nghệ sử dụng (Technology Stack & DevOps Tools)

Hệ thống được thiết kế với các công nghệ xử lý dữ liệu hiện đại kết hợp với quy trình DevOps chuẩn chỉnh:

* **Ngôn ngữ**: Python 3.9+ (thay thế cho Scala ở dự án gốc để dễ bảo trì).
* **Tầng Thu thập (Ingestion)**: Python WebSocket Client kết nối API WebSocket của Binance, mã hóa dữ liệu thành định dạng **Avro** trước khi gửi vào Kafka để tối ưu băng thông và quản lý schema.
* **Tầng Hàng đợi (Message Broker)**: Apache Kafka chạy trên Kubernetes (quản lý bởi Strimzi Kafka Operator, tích hợp schema registry hoặc Avro Schema).
* **Tầng Xử lý (Processing)**: PySpark (chạy dưới dạng SparkApplication điều phối bởi Spark-on-k8s-operator trên Kubernetes).
* **Tầng Lưu trữ (Lakehouse Storage - Bronze & Silver)**: Định dạng Delta Lake lưu trữ trên **AWS S3**.
* **Tầng Phục vụ (Serving Data Warehouse - Gold)**: **Azure Synapse Analytics** hoặc **Azure SQL Database**.
* **Tầng Trực quan hóa (Visualization)**: Power BI Desktop.
* **Hạ tầng & Điều phối (Infrastructure & Orchestration)**:
  * **Terraform**: Quản lý tài nguyên Cloud (S3 Buckets, Azure Synapse/SQL Databases, IAM roles, Service Principals, AWS EKS hoặc Minikube).
  * **Kubernetes (K8s)**: Minikube (môi trường local) hoặc AWS EKS (môi trường cloud) để chạy tất cả các pod dịch vụ.
  * **Helm**: Đóng gói và cài đặt các thành phần trên Kubernetes (Strimzi Kafka, Spark Operator).
* **Quy trình CI/CD**: GitHub Actions tự động kiểm thử code, build Docker images và kiểm tra mã nguồn Terraform.

---

## 3. Kiến trúc dữ liệu (Medallion Architecture)

Dòng dữ liệu di chuyển qua các dịch vụ Cloud như sau:

* **Tầng Bronze (Raw Layer - AWS S3)**:
  * Dữ liệu dạng **Avro** từ WebSocket của Binance được Kafka tiếp nhận.
  * Job PySpark đọc dữ liệu Avro từ Kafka, ghi trực tiếp các tệp ở dạng Avro (hoặc chuyển đổi thành Parquet) vào phân vùng thư mục Bronze trên **AWS S3 Bucket**.
  * Mục tiêu: Bảo toàn dữ liệu giao dịch gốc ở định dạng nhị phân tối ưu phục vụ kiểm toán và xử lý lại khi cần.

* **Tầng Silver (Cleaned Layer - AWS S3)**:
  * Job PySpark đọc dữ liệu thô dạng Avro từ S3 Bronze:
    * Giải mã Avro bằng cách sử dụng schema tương ứng, lọc bỏ các dòng dữ liệu bị lỗi mạng hoặc thiếu trường thông tin.
    * Định dạng lại kiểu dữ liệu (chuyển giá, khối lượng sang dạng số thực double, epoch timestamp sang datetime).
  * Ghi dữ liệu sạch này dưới dạng Delta Table hoặc Parquet phân vùng theo ngày vào **AWS S3 Bucket**.

* **Tầng Gold (Aggregated Layer - Azure Synapse / Azure SQL)**:
  * Job PySpark Structured Streaming đọc luồng dữ liệu liên tục từ thư mục Silver trên S3.
  * Thực hiện gom nhóm dữ liệu theo thời gian (ví dụ: cửa sổ trượt 1 phút, 5 phút kết hợp Watermark) để tính toán dữ liệu nến (OHLCV) và các chỉ số trung bình động (MA).
  * Sử dụng **Spark Azure Synapse Connector** (hoặc Spark SQL Server Connector) để ghi trực tiếp dữ liệu đã tổng hợp vào các bảng trong **Azure Synapse Analytics / Azure SQL Database**.

---

## 4. Kiến trúc DevOps & Điều phối Hạ tầng (DevOps & Orchestration)

Điểm nâng cấp lớn nhất của dự án nằm ở phần tự động hóa và phân phối tài nguyên hệ thống:

### A. Quản lý Hạ tầng bằng Terraform
Thư mục cấu hình Terraform sẽ quản lý các tài nguyên bao gồm:
* Khởi tạo Kubernetes Namespace và quản lý các Network Policy (tương tự như tệp `config.tf` của dự án gốc).
* Quản lý tài nguyên AWS: Khởi tạo S3 Bucket, thiết lập quyền IAM Policy và IAM Role để cho phép cụm Kubernetes truy cập đọc/ghi dữ liệu vào S3.
* Quản lý tài nguyên Azure: Khởi tạo Resource Group, Azure Synapse Analytics / Azure SQL Database, Service Principal và gán quyền RBAC thích hợp để Spark ghi dữ liệu.
* Khai báo Kubernetes Secret chứa AWS Credentials và Azure Service Principal Credentials một cách bảo mật.

### B. Điều phối Kubernetes (Kubernetes Orchestration)
Toàn bộ các ứng dụng được phân phối trong các Pod của cụm Kubernetes:
* **Kafka Cluster**: Thay vì cài đặt Kafka thủ công, dự án sẽ sử dụng Helm Chart cài đặt **Strimzi Kafka Operator**, giúp tự động hóa việc khởi tạo và vận hành cụm Kafka độ sẵn sàng cao thông qua các Custom Resource Definitions (CRDs).
* **PySpark Job**: Ứng dụng xử lý dữ liệu được đóng gói thành Docker Image chứa các thư viện Spark cần thiết (Kafka Connector, AWS S3 Connector, BigQuery Connector). Job được submit vào cụm Kubernetes dưới dạng một **SparkApplication** (CRD do `spark-on-k8s-operator` quản lý), cho phép tự động sinh ra các Pod Driver và Pod Executor để xử lý song song dữ liệu.
* **Crypto Producer**: Ứng dụng Python lấy dữ liệu được đóng gói thành Docker Image và chạy dưới dạng một Kubernetes Deployment với chính sách restart tự động khi có lỗi kết nối mạng.

### C. Quy trình CI/CD với GitHub Actions
Quy trình tích hợp liên tục tự động hóa các bước:
* Khi lập trình viên push code mới lên GitHub, workflow sẽ được kích hoạt để kiểm tra lỗi cú pháp (Linting) và chạy Unit Test.
* Tự động build lại Docker image cho `CryptoProducer` và Spark Image, sau đó đẩy lên Docker Hub hoặc Azure Container Registry (ACR).
* Tự động thực hiện các câu lệnh `terraform init` và `terraform plan` để kiểm tra tính hợp lệ của cấu hình hạ tầng trước khi triển khai thực tế.

---

## 5. Các bước triển khai chi tiết (Step-by-Step)

### Bước 1: Khởi tạo Hạ tầng bằng Terraform
* Cấu hình các file Terraform để tạo S3 Bucket, IAM Roles, Azure Synapse / Azure SQL Database, Azure Service Principal.
* Chạy `terraform apply` để cấp phát hạ tầng tự động.

### Bước 2: Thiết lập Kubernetes Cluster (Local bằng Minikube hoặc Cloud bằng AWS EKS)
* Khởi động cụm Kubernetes.
* Sử dụng Helm cài đặt:
  * Strimzi Kafka Operator để quản lý Kafka.
  * Spark-on-k8s-operator để quản lý các job PySpark.

### Bước 3: Đóng gói các Docker Images
* Viết Dockerfile cho `CryptoProducer` (chứa thư viện websocket-client, kafka-python, fastavro/avro).
* Viết Dockerfile cho PySpark Job (dựa trên base image Spark, tải trước các thư viện Spark-Avro JAR và các file jar để kết nối S3, Azure Synapse / Azure SQL vào thư mục `/opt/spark/jars`).
* Build và đẩy các images lên Docker Registry.

### Bước 4: Viết và Triển khai các K8s Manifests
* Viết tệp manifest YAML cho Kafka Cluster (Sử dụng Strimzi).
* Viết tệp manifest YAML cho `CryptoProducer` Deployment.
* Viết tệp manifest YAML cho `SparkApplication` (khai báo số lượng cores, memory cho Driver, Executor, và đường dẫn tới jar/python script).

### Bước 5: Triển khai các kịch bản xử lý dữ liệu PySpark
* Viết mã nguồn Python xử lý luồng dữ liệu cho 3 tầng Medallion.
* Submit các `SparkApplication` vào cụm Kubernetes để bắt đầu luồng xử lý thời gian thực từ Kafka lên S3 và Azure Synapse / Azure SQL.

### Bước 6: Kết nối BI Tools (Power BI)
* Cấu hình Power BI kết nối trực tiếp đến các bảng dữ liệu tổng hợp trong Azure Synapse / Azure SQL bằng chế độ DirectQuery để hoàn thiện dashboard.
