# Đánh giá & Kế hoạch triển khai: Crypto Real-time Data Pipeline

## Đánh giá tổng quan

### Điểm mạnh
- **Tech stack hiện đại, phù hợp thị trường 2026**: Medallion Architecture, Streaming, Multi-Cloud là những kỹ năng được tuyển dụng cao.
- **Đủ chiều sâu cho đồ án tốt nghiệp**: Kết hợp Data Engineering + DevOps + Cloud là điểm khác biệt lớn so với đồ án thông thường.
- **Đã có prototype**: `Practice/binance_to_avro.py` chứng minh kết nối WebSocket → Avro đã hoạt động.

### Vấn đề cần lưu ý (Quan trọng)

| Vấn đề | Mức độ | Giải pháp đề xuất |
|--------|--------|-------------------|
| **Kubernetes local quá nặng** – Minikube + Kafka + Spark cần 16GB+ RAM | Cao | Dùng **Docker Compose** cho local dev, K8s chỉ viết manifest để demo |
| **Multi-cloud tốn tiền** – AWS + Azure đồng thời | Trung bình | Dùng **AWS free tier** (12 tháng) + **Azure free tier** (Power BI + SQL Database) |
| **Scope quá lớn** – Đủ cho 1 team 3-4 người trong 6 tháng | Cao | Tách thành **MVP** và **"Nice to have"** |
| **Không có monitoring** | Thấp | Thêm Prometheus + Grafana vào cuối nếu còn thời gian |

### Kiến trúc đề xuất điều chỉnh

Vẫn giữ nguyên concept trong README, nhưng giảm độ phức tạp khi triển khai:

```
Binance WebSocket
       │
       ▼
CryptoProducer (Python)
       │  Avro-encoded messages
       ▼
 Apache Kafka  ◄── Docker Compose (local dev)
       │
       ▼
PySpark Structured Streaming
       │
  ┌────┴─────┐
  ▼          ▼
Bronze      Silver
(S3 - Avro) (S3 - Delta Lake)
                │
                ▼
              Gold
(Azure Synapse / Azure SQL)
        OHLCV + Moving Avg
                │
                ▼
          Power BI
         (Dashboard)
```

---

## Kế hoạch triển khai từng bước (MVP-first)

### GIAI ĐOẠN 1 – Nền tảng Local (Tuần 1-2)

**Mục tiêu**: Chạy được toàn bộ pipeline trên máy tính cá nhân trước khi lên Cloud.

#### Bước 1.1: Cấu trúc thư mục dự án

```
Crypto_Project/
├── Implement/                      ← Tài liệu hướng dẫn
├── producer/
│   ├── binance_producer.py         ← Nâng cấp từ Practice/binance_to_avro.py
│   ├── Dockerfile
│   └── requirements.txt
├── spark_jobs/
│   ├── bronze_job.py               ← Kafka → S3 (raw Avro)
│   ├── silver_job.py               ← S3 Bronze → S3 Silver (Delta Lake)
│   ├── gold_job.py                 ← S3 Silver → Azure Synapse / SQL (OHLCV)
│   └── Dockerfile
├── schemas/
│   └── trade_schema.avsc           ← Avro Schema tập trung
├── infrastructure/
│   ├── terraform/
│   │   ├── aws/                    ← S3, IAM
│   │   └── azure/                  ← Synapse/SQL, Service Principal
│   └── k8s/
│       ├── kafka/                  ← Strimzi KafkaCluster manifest
│       └── spark/                  ← SparkApplication manifests
├── tests/
│   ├── test_producer.py
│   └── test_spark_jobs.py
├── docker-compose.yml              ← Kafka + Zookeeper + Schema Registry
├── .github/workflows/
│   └── ci.yml                      ← CI/CD pipeline
├── Practice/                       ← Code gốc, giữ lại để tham khảo
└── README.md
```

#### Bước 1.2: Docker Compose cho Kafka local

File `docker-compose.yml` chạy 3 services:
- `zookeeper` – quản lý Kafka cluster metadata
- `kafka` – message broker, expose port 9092
- `schema-registry` – quản lý Avro schema tập trung, expose port 8081

#### Bước 1.3: Nâng cấp CryptoProducer

Từ `Practice/binance_to_avro.py` → `producer/binance_producer.py`:
- Gửi message vào Kafka topic thay vì ghi file
- Tích hợp Schema Registry để đăng ký Avro schema
- Xử lý reconnect tự động (exponential backoff)
- Support nhiều coin cùng lúc: BTC, ETH, BNB, SOL

---

### GIAI ĐOẠN 2 – Xử lý dữ liệu với PySpark (Tuần 3-4)

**Mục tiêu**: Viết 3 Spark jobs cho Medallion Architecture.

#### Bước 2.1: Bronze Job – `spark_jobs/bronze_job.py`

```
Kafka (topic: crypto-trades) → PySpark → S3/MinIO
                                          └── s3://crypto-lake/bronze/
                                              └── date=YYYY-MM-DD/
                                                  └── hour=HH/
                                                      └── *.avro
```

Logic:
- Đọc Avro stream từ Kafka
- Ghi raw data vào S3 (MinIO local), partition theo ngày/giờ
- Checkpoint để resume sau khi restart

#### Bước 2.2: Silver Job – `spark_jobs/silver_job.py`

```
S3 Bronze → PySpark → S3 Silver
                       └── s3://crypto-lake/silver/
                           └── symbol=BTCUSDT/
                               └── *.parquet (Delta format)
```

Transformations:
- Cast `price`, `quantity` sang `DoubleType`
- Convert `trade_time` (epoch ms) sang `TimestampType`
- Lọc bỏ records có giá trị null hoặc price <= 0
- Deduplicate theo trade ID (nếu có)

#### Bước 2.3: Gold Job – `spark_jobs/gold_job.py`

```
S3 Silver → PySpark Structured Streaming → Azure Synapse / Azure SQL
                                            └── database: crypto_gold
                                                ├── table: ohlcv_1m
                                                └── table: ohlcv_5m
```

Aggregations:
- **OHLCV** (Open, High, Low, Close, Volume) theo window 1 phút và 5 phút
- **Moving Average** MA7, MA20 trên Close price
- Watermark 10 phút để xử lý late data

---

### GIAI ĐOẠN 3 – Cloud Infrastructure với Terraform (Tuần 5-6)

**Mục tiêu**: Tự động hóa toàn bộ hạ tầng Cloud bằng code.

#### Bước 3.1: AWS (`infrastructure/terraform/aws/`)

| Resource | Mục đích |
|----------|----------|
| `aws_s3_bucket` | Lưu Bronze + Silver data |
| `aws_s3_bucket_versioning` | Bảo vệ dữ liệu |
| `aws_iam_role` | Role cho Spark truy cập S3 |
| `aws_iam_policy` | Quyền GetObject, PutObject, ListBucket |

#### Bước 3.2: Azure (`infrastructure/terraform/azure/`)

| Resource | Mục đích |
|----------|----------|
| `azurerm_mssql_database` | Database `crypto_gold` |
| `azurerm_mssql_table` | Tables `ohlcv_1m`, `ohlcv_5m` với schema |
| `azuread_application` | Service Principal cho Spark ghi dữ liệu |
| `azurerm_role_assignment` | Gán quyền ghi vào Database |

#### Bước 3.3: Secrets Management

- Azure service principal credentials → Kubernetes Secret `azure-credentials`

---

### GIAI ĐOẠN 4 – Docker & Kubernetes (Tuần 7-8)

**Mục tiêu**: Container hóa toàn bộ, viết K8s manifests.

#### Bước 4.1: Dockerfile cho Producer

```dockerfile
FROM python:3.9-slim
# Cài: kafka-python, websocket-client, fastavro, confluent-kafka
```

#### Bước 4.2: Dockerfile cho Spark Jobs

```dockerfile
FROM apache/spark:3.5.0-python3
# Copy JARs: spark-avro, hadoop-aws, spark-mssql-connector (hoặc synapse connector)
```

#### Bước 4.3: K8s Manifests

- `infrastructure/k8s/kafka/kafka-cluster.yaml` – Strimzi KafkaCluster CRD
- `infrastructure/k8s/spark/producer-deployment.yaml` – CryptoProducer Deployment
- `infrastructure/k8s/spark/bronze-spark-app.yaml` – SparkApplication CRD
- `infrastructure/k8s/spark/silver-spark-app.yaml` – SparkApplication CRD
- `infrastructure/k8s/spark/gold-spark-app.yaml` – SparkApplication CRD

---

### GIAI ĐOẠN 5 – CI/CD & Dashboard (Tuần 9-10)

**Mục tiêu**: Tự động hóa build pipeline + Dashboard trực quan.

#### Bước 5.1: GitHub Actions (`.github/workflows/ci.yml`)

Trigger on push to `main` / pull request:
1. `flake8` linting Python code
2. `pytest` unit tests
3. Docker build & push to Docker Hub
4. `terraform fmt` + `terraform validate`

#### Bước 5.2: Power BI Dashboard

Kết nối Azure Synapse / Azure SQL → Power BI (Power BI Desktop miễn phí):
- **Candlestick chart**: OHLCV theo thời gian
- **Line chart**: Moving Average MA7 vs MA20
- **Scorecard**: Giá hiện tại, % thay đổi 24h
- **Table**: Ranking volume theo coin

---

## Thứ tự ưu tiên

| Ưu tiên | Component | Bắt buộc? |
|---------|-----------|-----------|
| 1 | Producer + Kafka + Bronze Job | **Bắt buộc** |
| 2 | Silver + Gold Job + Azure Synapse / SQL | **Bắt buộc** |
| 3 | Terraform AWS + Azure | **Bắt buộc** |
| 4 | Dockerfile + Docker Compose | **Bắt buộc** |
| 5 | Power BI Dashboard | **Bắt buộc** |
| 6 | GitHub Actions CI/CD | Nên có |
| 7 | Kubernetes manifests | Nên có |
| 8 | Monitoring (Prometheus/Grafana) | Tùy chọn |

---

## Công cụ cần cài đặt

| Công cụ | Mục đích | Link |
|---------|----------|------|
| Docker Desktop | Chạy Kafka local | docker.com |
| Python 3.9+ | Runtime | python.org |
| Java 11 (JDK) | Chạy PySpark | adoptium.net |
| Terraform CLI | IaC | terraform.io |
| AWS CLI | Tương tác S3 | aws.amazon.com/cli |
| Azure CLI | Tương tác Synapse/SQL | learn.microsoft.com/cli/azure |
| kubectl | Tương tác Kubernetes | kubernetes.io |
| Helm | Cài đặt chart trên K8s | helm.sh |
