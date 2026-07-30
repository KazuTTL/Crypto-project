# Cấu trúc Dự án theo Phase - Crypto Data Pipeline

## 🎯 Tổng quan Kiến trúc

Dự án được chia thành **9 Phase** tương ứng với các folder chính. Mỗi phase là một "cụm công việc" độc lập nhưng kết nối với nhau:

```
┌─────────────────────────────────────────────────────────────────┐
│                    PHASE 1: DATA INGESTION                      │
│              (Producer - kết nối Binance WebSocket)             │
│                    Output: Kafka Topic                          │
└────────────────────────────┬────────────────────────────────────┘
                             ↓
┌─────────────────────────────────────────────────────────────────┐
│           PHASE 2: BRONZE LAYER (Data Lake - Raw)               │
│      (Spark Streaming Job đọc Kafka → ghi ADLS Gen2 Parquet)    │
│               Output: ADLS Gen2 Raw Parquet Files               │
└────────────────────────────┬────────────────────────────────────┘
                             ↓
┌─────────────────────────────────────────────────────────────────┐
│           PHASE 3: SILVER LAYER (Data Lake - Clean)             │
│ (Spark Streaming Job đọc Bronze → làm sạch → ghi Delta Lake)    │
│             Output: ADLS Gen2 Silver Delta Tables               │
└────────────────────────────┬────────────────────────────────────┘
                             ↓
┌─────────────────────────────────────────────────────────────────┐
│         PHASE 4: GOLD LAYER (Data Warehouse - Aggregated)       │
│(Spark Streaming Job đọc Silver → tính OHLCV → ghi Synapse/SQL)  │
│       Output: Azure Synapse/SQL ohlcv_1m, ohlcv_5m Tables       │
└────────────────────────────┬────────────────────────────────────┘
                             ↓
┌─────────────────────────────────────────────────────────────────┐
│                    PHASE 5: VISUALIZATION                       │
│      (Power BI kết nối Azure Synapse/Azure SQL → Dashboard)     │
│              Output: Interactive BI Dashboard                   │
└─────────────────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────────────────┐
│              PHASE 6-9: INFRASTRUCTURE & DEVOPS                 │
│  6. Terraform (ADLS Gen2 + Azure Synapse / SQL)                 │
│  7. Docker (Containerize Producer + Spark Jobs)                 │
│  8. Kubernetes (Orchestrate Kafka, Producer, Spark Jobs)        │
│  9. CI/CD (GitHub Actions - automate build & test)              │
└─────────────────────────────────────────────────────────────────┘
```

---

## 📁 Cấu trúc Folder Chi tiết

```
Crypto_Project/
│
├── Implement/                               # 📚 Tài liệu hướng dẫn
│   ├── 00_danh_gia_va_ke_hoach.md
│   ├── 01_huong_dan_code_va_kien_thuc.md
│   ├── 02_cau_truc_project_theo_phase.md    (file này)
│   └── 03_kien_truc_azure_native.md         # Kiến trúc Azure Native mới
│
├── schemas/
│   └── trade_schema.avsc                    # Avro schema định nghĩa dữ liệu
│
├── Phase_1_Data_ingestion/                  # Ingestion - WebSocket → Kafka
│   ├── binance_producer.py                  # Main code producer
│   ├── kafka_config.py                      # Kafka connection config
│   ├── requirements.txt                     # pip dependencies
│   ├── Dockerfile                           # Container image
│   └── .env.example                         # Environment variables template
│
├── Phase_2_Bronze_Layer/                    # Bronze Layer (Raw)
│   ├── bronze_job.py                        # Kafka → ADLS Gen2 raw Parquet
│   ├── bronze_config.py                     # Config cho Bronze
│   └── spark_utils.py                       # Helper functions & Spark session setup
│
├── Phase_3_Silver_Layer/                    # Silver Layer (Cleaned)
│   ├── silver_job.py                        # ADLS Gen2 Bronze → ADLS Gen2 Delta (clean)
│   └── transformations.py                   # Các hàm biến đổi dữ liệu (Pure Functions)
│
├── Phase_4_Gold_Layer/                      # Gold Layer (Aggregated)
│   ├── gold_job.py                          # ADLS Gen2 Silver → Azure Synapse (OHLCV)
│   ├── aggregations.py                      # Logic tính toán OHLCV & MA
│   └── requirements.txt
```
│
├── ─── PHASE 5: VISUALIZATION ───
├── dashboards/
│   ├── power_bi/
│   │   ├── README.md                        # Power BI setup guide
│   │   └── dashboard_config.pbix            # Power BI template (mockup file)
│   └── sample_queries.sql                   # Sample SQL Server queries
│
├── ─── PHASE 6: INFRASTRUCTURE (TERRAFORM) ───
├── infrastructure/
│   ├── terraform/
│   │   ├── main.tf                          # Main entry point
│   │   ├── variables.tf                     # Variable definitions
│   │   ├── outputs.tf                       # Output values
│   │   ├── terraform.tfvars.example         # Example values
│   │   │
│   │   ├── aws/
│   │   │   ├── s3.tf                        # S3 bucket definitions
│   │   │   ├── iam.tf                       # IAM roles & policies
│   │   │   └── variables.tf                 # AWS-specific variables
│   │   │
│   │   └── azure/
│   │       ├── mssql.tf                     # SQL database & tables
│   │       ├── service_principal.tf         # Service principal setup
│   │       └── variables.tf                 # Azure-specific variables
│   │
│   ├── ─── PHASE 7: DOCKER (CONTAINERIZATION) ───
│   ├── docker/
│   │   ├── producer/
│   │   │   └── Dockerfile                   # Producer image
│   │   ├── spark/
│   │   │   └── Dockerfile                   # Spark base image
│   │   └── docker-compose.yml               # Local dev stack (Kafka, MinIO, etc)
│   │
│   ├── ─── PHASE 8: KUBERNETES ───
│   └── k8s/
│       ├── namespace.yaml                   # K8s namespace
│       ├── secrets.yaml                     # Secrets (AWS, Azure credentials)
│       │
│       ├── kafka/
│       │   ├── kafka-cluster.yaml           # Strimzi KafkaCluster CRD
│       │   └── topics.yaml                  # Kafka topics definition
│       │
│       └── spark/
│           ├── spark-operator-values.yaml   # Spark operator Helm values
│           ├── producer-deployment.yaml     # Producer Deployment
│           ├── bronze-spark-app.yaml        # Bronze SparkApplication CRD
│           ├── silver-spark-app.yaml        # Silver SparkApplication CRD
│           └── gold-spark-app.yaml          # Gold SparkApplication CRD
│
├── ─── PHASE 9: CI/CD ───
├── .github/
│   └── workflows/
│       ├── ci.yml                           # PR: lint, test, build Docker
│       └── cd.yml                           # Push to main: deploy to cloud
│
├── tests/
│   ├── unit/
│   │   ├── test_producer.py
│   │   ├── test_bronze_job.py
│   │   ├── test_silver_job.py
│   │   └── test_gold_job.py
│   ├── integration/
│   │   └── test_end_to_end.py
│   └── conftest.py
│
├── Practice/                                # Original code (keep as reference)
│   ├── binance_to_avro.py
│   └── binance_trades.avro
│
├── docker-compose.yml                      # Local dev (Kafka, MinIO, Schema Registry)
├── .gitignore
├── README.md
└── .env.example                            # Environment variables template

```

---

## 📊 Phase 1: DATA INGESTION - Producer

### Mục tiêu
Kết nối Binance WebSocket API → Serialize thành Avro → Gửi vào Kafka Topic

### Folder: `producer/`
- **Input**: Binance WebSocket stream (real-time trade data)
- **Output**: Kafka topic `crypto-trades` (Avro-encoded messages)
- **Technology**: Python 3.9+, websockets, kafka-python, fastavro

### File chính
| File | Mục đích |
|------|----------|
| `binance_producer.py` | Main producer logic - async, WebSocket connection, error handling |
| `kafka_config.py` | Kafka broker config, topic settings |
| `requirements.txt` | Python dependencies |
| `Dockerfile` | Container image (python:3.9-slim + packages) |
| `.env.example` | Environment variables (KAFKA_BOOTSTRAP_SERVERS, coins, etc) |

### Workflow
```
Binance WebSocket
  (BTC/USD, ETH/USD, ...)
        ↓
   binance_producer.py
        ↓
Transform JSON → Avro dict
        ↓
  Kafka Producer
        ↓
Kafka Topic: crypto-trades
(partition by coin symbol)
```

### Checklist
- [ ] Tạo schema file: `schemas/trade_schema.avsc`
- [ ] Viết `producer/binance_producer.py` (async, reconnect logic)
- [ ] Viết `producer/kafka_config.py`
- [ ] Viết `producer/requirements.txt`
- [ ] Test local: `docker-compose up` → run producer → capture 10 messages
- [ ] Viết `producer/Dockerfile`

---

## 📊 Phase 2: BRONZE LAYER - Raw Data Ingestion

### Mục tiêu
Kafka → Spark Structured Streaming → ADLS Gen2 Raw Parquet (no transformation)

### Folder: `Phase_2_Bronze_Layer/`
- **Input**: Kafka topic `crypto-trades` (Avro messages)
- **Output**: ADLS Gen2 `abfs://crypto-lake@<account>.dfs.core.windows.net/bronze/` (Parquet files, partitioned by date/hour)
- **Technology**: PySpark Structured Streaming, Kafka connector, Azure Storage connector

### File chính
| File | Mục đích |
|------|----------|
| `bronze_job.py` | Main Bronze job - readStream from Kafka → writeStream to ADLS Gen2 |
| `bronze_config.py` | Configuration: Kafka broker, ADLS paths, checkpoints |
| `spark_utils.py` | Helper functions (schema loading, Spark Session setup) |

### Data Flow
```
Kafka topic: crypto-trades
  (Avro-encoded)
        ↓
 PySpark readStream
        ↓
Deserialize Avro → DataFrame
        ↓
Add metadata columns
(processing_time, date, hour)
        ↓
 writeStream (append mode)
        ↓
ADLS Gen2 location:
abfs://crypto-lake@<account>.dfs.core.windows.net/bronze/
├── date=2024-01-15/
│   ├── hour=10/part-*.parquet
│   └── hour=11/part-*.parquet
```

### Checklist
- [x] Viết `Phase_2_Bronze_Layer/bronze_job.py`
- [x] Viết `Phase_2_Bronze_Layer/bronze_config.py`
- [x] Viết `Phase_2_Bronze_Layer/spark_utils.py` (shared utilities)
- [ ] Test: Run bronze job with local Kafka/MinIO
- [ ] Verify: Check ADLS Gen2 folder structure

---

## 📊 Phase 3: SILVER LAYER - Data Cleaning

### Mục tiêu
ADLS Gen2 Bronze (raw Parquet) → Spark Streaming Job → ADLS Gen2 Silver (Delta Lake, cleaned)

### Folder: `Phase_3_Silver_Layer/`
- **Input**: ADLS Gen2 Bronze Parquet files (read stream)
- **Output**: ADLS Gen2 `abfs://crypto-lake@<account>.dfs.core.windows.net/silver/` (Delta Lake format, partitioned by symbol)
- **Technology**: PySpark Structured Streaming, Delta Lake, data quality checks

### File chính
| File | Mục đích |
|------|----------|
| `silver_job.py` | Main Silver streaming job - read Bronze stream → transform → write Silver stream |
| `transformations.py` | Data transforms & quality validation: pure functions |

### Data Transformations
```
ADLS Gen2 Bronze (Parquet)
  {symbol, price: 123.45, quantity: 1.5, trade_time: 1234567890}
        ↓
1. Read Stream
        ↓
2. Data quality checks (Pure Functions):
   - Filter: price > 0
   - Filter: quantity > 0
   - Drop nulls
        ↓
3. Deduplication:
   - dropDuplicates by trade_id with Watermark
        ↓
ADLS Gen2 Silver (Delta Lake)
├── symbol=BTCUSDT/
│   ├── _delta_log/
│   ├── part-001.parquet
│   └── part-002.parquet
```

### Checklist
- [ ] Viết `Phase_3_Silver_Layer/silver_job.py` (Streaming)
- [ ] Viết `Phase_3_Silver_Layer/transformations.py` (Pure functions)
- [ ] Test: Run silver streaming job on Bronze data
- [ ] Verify: Check Delta Lake _delta_log/ structure in ADLS Gen2

---

## 📊 Phase 4: GOLD LAYER - Business Aggregation

### Mục tiêu
ADLS Gen2 Silver (Delta) → Spark Structured Streaming → Azure Synapse / Azure SQL (OHLCV + Moving Avg)

### Folder: `Phase_4_Gold_Layer/`
- **Input**: ADLS Gen2 Silver Delta Lake tables (read stream)
- **Output**: Azure Synapse / Azure SQL tables (ohlcv_1m, ohlcv_5m)
- **Technology**: PySpark Structured Streaming, Window functions, Watermark

### File chính
| File | Mục đích |
|------|----------|
| `gold_job.py` | Main Gold job - read Silver stream → aggregate → write Azure Synapse / SQL |
| `aggregations.py` | OHLCV & Moving Average (MA) calculation |

### Data Aggregation
```
ADLS Gen2 Silver (Delta Lake)
Individual trades:
{symbol, price, quantity, trade_time, ...}
        ↓
1. Watermark: chấp nhận late data +10 min
        ↓
2. Window 1 phút:
   GROUP BY window(trade_time, "1 minute"), symbol
        ↓
3. OHLCV calculation:
   - Open: first price in window
   - High: max price
   - Low: min price
   - Close: last price
   - Volume: sum quantity
        ↓
4. Moving Average (7-min, 20-min)
        ↓
5. writeStream to Azure Synapse / SQL (Update mode)
        ↓
Azure SQL / Synapse tables:
- crypto_gold.ohlcv_1m
  {timestamp, symbol, open, high, low, close, volume, ma7, ma20}
- crypto_gold.ohlcv_5m
  {timestamp, symbol, open, high, low, close, volume, ma7, ma20}
```

### Checklist
- [ ] Viết `Phase_4_Gold_Layer/gold_job.py`
- [ ] Viết `Phase_4_Gold_Layer/aggregations.py`
- [ ] Setup Azure Synapse / SQL Database
- [ ] Test: Run gold job, check database tables
- [ ] Verify: Sample queries on SQL Server/Synapse

---

## 📊 Phase 5: VISUALIZATION - Dashboard

### Mục tiêu
Azure Synapse/SQL → Power BI → Interactive Dashboard

### Folder: `dashboards/`
- **Input**: Azure SQL/Synapse tables (ohlcv_1m, ohlcv_5m)
- **Output**: Power BI dashboard (public or private)
- **Technology**: Power BI Desktop, SQL Server connectors

### Files
| File | Mục đích |
|------|----------|
| `power_bi/README.md` | Setup guide for Power BI |
| `power_bi/dashboard_config.pbix` | Power BI template file |
| `sample_queries.sql` | Sample SQL queries for dashboards |

### Dashboard Components
1. **OHLCV Candlestick Chart**
   - X-axis: Time (window_start)
   - Y-axis: Price (open, high, low, close)
   - Filter: Symbol, date range

2. **Moving Average Line Chart**
   - MA7 vs MA20 comparison
   - Filter: Single symbol

3. **Volume Bar Chart**
   - Volume per 1-min window
   - Stacked by symbol

4. **Price Change Scorecard**
   - Current price
   - 24h change %
   - 24h change amount

5. **Trading Volume Table**
   - Symbol | Total Volume | Trade Count | Avg Price

### Checklist
- [ ] Create Azure SQL database `crypto_gold`
- [ ] Create tables: ohlcv_1m, ohlcv_5m in SQL Database
- [ ] Setup Power BI Desktop
- [ ] Create new dashboard
- [ ] Connect Power BI to Azure SQL / Synapse
- [ ] Add candlestick chart (OHLCV)
- [ ] Add moving average chart
- [ ] Add volume chart
- [ ] Add scorecards (price, % change)
- [ ] Add filters (symbol, date range)
- [ ] Share dashboard publicly (optional)

---

## 📊 Phase 6: INFRASTRUCTURE - Terraform

### Mục tiêu
Tự động hóa tạo Azure ADLS Gen2 + Azure SQL bằng Terraform (IaC)

### Folder: `infrastructure/terraform/`
- **Input**: Terraform configuration files
- **Output**: Deployed Azure storage + Azure SQL resources
- **Technology**: Terraform, AzureRM provider

### Files
| File | Mục đích |
|------|----------|
| `main.tf` | Provider config, module calls |
| `variables.tf` | Input variables (Azure tenant/subscription, regions) |
| `outputs.tf` | Output values (ADLS Gen2 URL, Azure SQL server name) |
| `terraform.tfvars.example` | Example variable values |
| `azure/storage.tf` | Storage account & ADLS Gen2 container setup |
| `azure/mssql.tf` | SQL database, tables, schemas |

### Resources to Create

#### Azure
- Azure Storage Account: `cryptodata2026` (enable hierarchical namespace)
- ADLS Gen2 Container: `crypto-lake`
- SQL Database: `crypto_gold`
- SQL Tables:
  - `ohlcv_1m` with schema (timestamp, symbol, open, high, low, close, volume, ma7, ma20)
  - `ohlcv_5m` with schema

### Checklist
- [ ] Setup Azure account + credentials
- [ ] Viết `infrastructure/terraform/main.tf`
- [ ] Viết `infrastructure/terraform/variables.tf`
- [ ] Viết `infrastructure/terraform/outputs.tf`
- [ ] Viết `infrastructure/terraform/azure/storage.tf`
- [ ] Viết `infrastructure/terraform/azure/mssql.tf`
- [ ] Run `terraform init`
- [ ] Run `terraform plan` (review changes)
- [ ] Run `terraform apply` (deploy to cloud)
- [ ] Verify: Check Azure Portal for Storage Account & SQL Database

---

## 📊 Phase 7: DOCKER - Containerization

### Mục tiêu
Đóng gói Producer + Spark Jobs thành Docker images

### Folder: `infrastructure/docker/`
- **Input**: Source code (producer/, spark_jobs/)
- **Output**: Docker images (pushed to Docker Hub or GCR)
- **Technology**: Docker, Docker Compose

### Files
| File | Mục đích |
|------|----------|
| `producer/Dockerfile` | Producer image (python:3.9-slim + packages) |
| `spark/Dockerfile` | Spark base image (apache/spark:3.5.0 + JARs) |
| `docker-compose.yml` | Local dev stack (Kafka, Zookeeper, MinIO, Schema Registry) |

### Docker Images

#### Producer Image
```dockerfile
FROM python:3.9-slim
WORKDIR /app
COPY producer/ .
RUN pip install -r requirements.txt
CMD ["python", "binance_producer.py"]
```

#### Spark Base Image
```dockerfile
FROM apache/spark:3.5.0-python3
# Copy JARs for connectors:
# - spark-avro
# - hadoop-azure (ADLS Gen2 connector)
# - spark-mssql-connector (or SQL Server JDBC)
```

#### docker-compose.yml (Local Dev)
```yaml
services:
  zookeeper:
    image: bitnami/zookeeper:latest
  kafka:
    image: bitnami/kafka:latest
  schema-registry:
    image: confluentinc/cp-schema-registry:latest
  azurite:
    image: mcr.microsoft.com/azure-storage/azurite  # Local Azure Storage
```

### Checklist
- [ ] Viết `producer/Dockerfile`
- [ ] Viết `spark/Dockerfile` with JARs
- [ ] Viết `docker-compose.yml`
- [ ] Test: `docker-compose up` → start services
- [ ] Build producer image: `docker build -t producer:latest producer/`
- [ ] Build spark image: `docker build -t spark-base:latest spark/`
- [ ] Push to Docker Hub: `docker push yourusername/producer:latest`
- [ ] Verify: `docker images` → see custom images

---

## 📊 Phase 8: KUBERNETES - Orchestration

### Mục tiêu
Triển khai Producer + Spark Jobs lên Kubernetes cluster (local Minikube hoặc cloud EKS)

### Folder: `infrastructure/k8s/`
- **Input**: Kubernetes manifests (YAML files)
- **Output**: Running pods on K8s cluster (Kafka, Producer, Spark jobs)
- **Technology**: Kubernetes, Helm, Strimzi (Kafka operator), Spark operator

### Files
| File | Mục đích |
|------|----------|
| `namespace.yaml` | K8s namespace `crypto` |
| `secrets.yaml` | Kubernetes secrets (AWS creds, Azure Service Principal key) |
| `kafka/kafka-cluster.yaml` | Strimzi KafkaCluster CRD |
| `kafka/topics.yaml` | Kafka topics definition (crypto-trades) |
| `spark/producer-deployment.yaml` | Producer Deployment |
| `spark/bronze-spark-app.yaml` | Bronze SparkApplication CRD |
| `spark/silver-spark-app.yaml` | Silver SparkApplication CRD |
| `spark/gold-spark-app.yaml` | Gold SparkApplication CRD |

### K8s Architecture
```
┌─────────────────────────────────────────┐
│      Kubernetes Cluster (crypto ns)    │
│                                         │
│  ┌──────────────────────────────────┐  │
│  │  Strimzi Kafka Operator          │  │
│  │  ├── KafkaCluster CRD            │  │
│  │  │   ├── kafka-broker-0          │  │
│  │  │   ├── kafka-broker-1          │  │
│  │  │   ├── kafka-broker-2          │  │
│  │  │   └── zookeeper               │  │
│  │  └── Topics: crypto-trades       │  │
│  └──────────────────────────────────┘  │
│                  ↑                      │
│  ┌──────────────────────────────────┐  │
│  │  Producer Deployment             │  │
│  │  └── binance-producer-pod        │  │
│  └──────────────────────────────────┘  │
│                  ↓                      │
│  ┌──────────────────────────────────┐  │
│  │  Spark Operator                  │  │
│  │  ├── Bronze SparkApp             │  │
│  │  │   ├── driver pod              │  │
│  │  │   └── executor pods (3)       │  │
│  │  ├── Silver SparkApp             │  │
│  │  │   ├── driver pod              │  │
│  │  │   └── executor pods (2)       │  │
│  │  └── Gold SparkApp               │  │
│  │      ├── driver pod              │  │
│  │      └── executor pods (2)       │  │
│  └──────────────────────────────────┘  │
└─────────────────────────────────────────┘
```

### Checklist
- [ ] Setup Kubernetes cluster (Minikube local or AWS EKS)
- [ ] Install Helm package manager
- [ ] Install Strimzi Kafka Operator via Helm
- [ ] Install Spark Operator via Helm
- [ ] Viết `infrastructure/k8s/namespace.yaml`
- [ ] Viết `infrastructure/k8s/secrets.yaml` (AWS + GCP credentials)
- [ ] Viết `infrastructure/k8s/kafka/kafka-cluster.yaml`
- [ ] Viết `infrastructure/k8s/kafka/topics.yaml`
- [ ] Viết `infrastructure/k8s/spark/producer-deployment.yaml`
- [ ] Viết `infrastructure/k8s/spark/bronze-spark-app.yaml`
- [ ] Viết `infrastructure/k8s/spark/silver-spark-app.yaml`
- [ ] Viết `infrastructure/k8s/spark/gold-spark-app.yaml`
- [ ] Apply manifests: `kubectl apply -f infrastructure/k8s/`
- [ ] Verify: `kubectl get pods -n crypto`
- [ ] Monitor logs: `kubectl logs -f pod-name -n crypto`

---

## 📊 Phase 9: CI/CD - GitHub Actions

### Mục tiêu
Tự động hóa build, test, push Docker images, deploy Terraform khi push code

### Folder: `.github/workflows/`
- **Input**: Git push events
- **Output**: Built Docker images (in registry), deployed infrastructure
- **Technology**: GitHub Actions

### Files
| File | Mục đích |
|------|----------|
| `ci.yml` | CI pipeline: lint, test, build Docker (on PR) |
| `cd.yml` | CD pipeline: deploy to cloud (on merge to main) |

### Workflow Triggers

#### CI Workflow (`.github/workflows/ci.yml`)
Triggers on: `pull_request`, `push to feature branches`

Steps:
1. **Lint Python code** (`flake8`, `black`)
   ```bash
   flake8 producer/ spark_jobs/ tests/
   ```

2. **Run Unit Tests** (`pytest`)
   ```bash
   pytest tests/unit/ -v
   ```

3. **Terraform Validation**
   ```bash
   terraform fmt -check infrastructure/terraform/
   terraform validate infrastructure/terraform/
   ```

4. **Build Docker Images** (don't push yet)
   ```bash
   docker build -t producer:${{ github.sha }} producer/
   docker build -t spark-base:${{ github.sha }} spark/
   ```

#### CD Workflow (`.github/workflows/cd.yml`)
Triggers on: `push to main branch`

Steps:
1. **Run integration tests** (with local Kafka/MinIO)
2. **Push Docker images** to Docker Hub/GCR
3. **Deploy Terraform** (terraform apply)
   ```bash
   terraform apply -auto-approve
   ```
4. **Update K8s deployment** (kubectl apply)

### Checklist
- [ ] Viết `.github/workflows/ci.yml`
- [ ] Viết `.github/workflows/cd.yml`
- [ ] Setup Docker Hub account (or GCR)
- [ ] Add GitHub secrets: DOCKER_USERNAME, DOCKER_PASSWORD
- [ ] Add GitHub secrets: AWS_ACCESS_KEY, AWS_SECRET_KEY
- [ ] Add GitHub secrets: GCP_SERVICE_ACCOUNT_KEY
- [ ] Push code to GitHub
- [ ] Verify: Check Actions tab → see CI workflow run
- [ ] Merge to main → Verify: CD workflow runs

---

## 🎯 Execution Order

### Tuần 1-2: Core Data Pipeline
1. **Phase 1**: Producer (Binance → Kafka)
2. **Phase 2**: Bronze Job (Kafka → S3 raw)
3. **Phase 3**: Silver Job (S3 raw → S3 clean)
4. **Phase 4**: Gold Job (S3 clean → Azure Synapse / SQL)

### Tuần 3: Visualization + Infrastructure
5. **Phase 5**: Power BI Dashboard
6. **Phase 6**: Terraform (AWS + Azure)

### Tuần 4: Containerization + Orchestration
7. **Phase 7**: Docker (build images, docker-compose)
8. **Phase 8**: Kubernetes (deploy stack)

### Tuần 5: CI/CD
9. **Phase 9**: GitHub Actions (automate build & test)

---

## ✅ Completion Checklist

### Phase 1 ✅
- [ ] Schema defined (trade_schema.avsc)
- [ ] Producer code written
- [ ] Local Kafka running (docker-compose)
- [ ] Producer sends messages to Kafka ✓

### Phase 2 ✅
- [ ] Bronze job code written
- [ ] Spark reads Kafka, writes S3 raw
- [ ] Verify S3 folder structure

### Phase 3 ✅
- [ ] Silver job code written
- [ ] Spark reads Bronze, writes Delta Lake
- [ ] Data quality checks pass

### Phase 4 ✅
- [ ] Gold job code written
- [ ] Spark aggregates OHLCV, moves MA
- [ ] Azure SQL / Synapse tables populated

### Phase 5 ✅
- [ ] Power BI dashboard created
- [ ] Charts configured (candlestick, MA, volume)
- [ ] Dashboard accessible and shared

### Phase 6 ✅
- [ ] Terraform code written
- [ ] S3 bucket created via Terraform
- [ ] Azure SQL database created via Terraform
- [ ] IAM roles configured

### Phase 7 ✅
- [ ] Producer Docker image built
- [ ] Spark Docker image built
- [ ] docker-compose.yml working locally
- [ ] Images pushed to registry

### Phase 8 ✅
- [ ] K8s manifests written
- [ ] Kafka cluster running on K8s
- [ ] Producer pod running
- [ ] Spark jobs running on K8s

### Phase 9 ✅
- [ ] CI workflow builds and tests code
- [ ] CD workflow deploys to cloud
- [ ] GitHub Actions running automatically

---

## 📞 Support & Resources

### Kafka Documentation
- Kafka Concepts: https://kafka.apache.org/documentation/#concepts
- Confluent Schema Registry: https://docs.confluent.io/platform/current/schema-registry/

### PySpark
- RDD, DataFrame, SQL: https://spark.apache.org/docs/latest/
- Structured Streaming: https://spark.apache.org/docs/latest/structured-streaming-programming-guide.html

### Cloud & Infrastructure
- AWS S3: https://docs.aws.amazon.com/s3/
- Azure Synapse: https://learn.microsoft.com/en-us/azure/synapse-analytics/
- Terraform AWS Provider: https://registry.terraform.io/providers/hashicorp/aws/
- Terraform AzureRM Provider: https://registry.terraform.io/providers/hashicorp/azurerm/

### Kubernetes
- K8s Concepts: https://kubernetes.io/docs/concepts/
- Strimzi Kafka Operator: https://strimzi.io/
- Spark Operator: https://github.com/kubeflow/spark-operator

### GitHub Actions
- GitHub Actions Docs: https://docs.github.com/en/actions
- Workflow syntax: https://docs.github.com/en/actions/using-workflows/workflow-syntax-for-github-actions
