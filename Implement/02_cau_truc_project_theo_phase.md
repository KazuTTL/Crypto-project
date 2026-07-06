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
│           PHASE 2: BRONZE LAYER (Data Lake - Raw)              │
│           (Spark Job đọc Kafka → ghi S3 Avro)                  │
│                  Output: S3 Raw Avro Files                      │
└────────────────────────────┬────────────────────────────────────┘
                             ↓
┌─────────────────────────────────────────────────────────────────┐
│           PHASE 3: SILVER LAYER (Data Lake - Clean)            │
│        (Spark Job đọc Bronze Avro → ghi S3 Delta Lake)         │
│              Output: S3 Delta Lake Tables                       │
└────────────────────────────┬────────────────────────────────────┘
                             ↓
┌─────────────────────────────────────────────────────────────────┐
│         PHASE 4: GOLD LAYER (Data Warehouse - Aggregated)      │
│     (Spark Job đọc Silver → tính OHLCV → ghi Azure Synapse/SQL)│
│       Output: Azure Synapse/SQL ohlcv_1m, ohlcv_5m Tables       │
└────────────────────────────┬────────────────────────────────────┘
                             ↓
┌─────────────────────────────────────────────────────────────────┐
│                    PHASE 5: VISUALIZATION                       │
│      (Power BI kết nối Azure Synapse/Azure SQL → Dashboard)     │
│              Output: Interactive BI Dashboard                   │
└─────────────────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────────────────┐
│              PHASE 6-9: INFRASTRUCTURE & DEVOPS                │
│  6. Terraform (AWS S3 + Azure Synapse / SQL)                    │
│  7. Docker (Containerize Producer + Spark Jobs)                │
│  8. Kubernetes (Orchestrate Kafka, Producer, Spark Jobs)       │
│  9. CI/CD (GitHub Actions - automate build & test)            │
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
│   └── 02_cau_truc_project_theo_phase.md    (file này)
│
├── schemas/
│   └── trade_schema.avsc                    # Avro schema định nghĩa dữ liệu
│
├── ─── PHASE 1: DATA INGESTION ───
├── producer/                                # Producer - WebSocket → Kafka
│   ├── binance_producer.py                  # Main code
│   ├── kafka_config.py                      # Kafka connection config
│   ├── requirements.txt                     # pip dependencies
│   ├── Dockerfile                           # Container image
│   └── .env.example                         # Environment variables template
│
├── ─── PHASE 2: BRONZE LAYER ───
├── spark_jobs/
│   ├── bronze/
│   │   ├── bronze_job.py                    # Kafka → S3 raw Avro
│   │   ├── bronze_config.py
│   │   └── spark_utils.py                   # Helper functions
│   │
│   ├── ─── PHASE 3: SILVER LAYER ───
│   ├── silver/
│   │   ├── silver_job.py                    # S3 Bronze Avro → S3 Delta (clean)
│   │   ├── data_quality.py                  # Data quality checks
│   │   └── transformations.py               # Data transformations
│   │
│   ├── ─── PHASE 4: GOLD LAYER ───
│   ├── gold/
│   │   ├── gold_job.py                      # S3 Silver → Azure Synapse / SQL (OHLCV)
│   │   ├── aggregations.py                  # OHLCV calculations
│   │   └── moving_average.py                # MA7, MA20 calculations
│   │
│   ├── requirements.txt                     # PySpark dependencies
│   ├── Dockerfile                           # Spark base image
│   └── entrypoint.sh                        # Spark job launcher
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
Kafka → Spark Structured Streaming → S3 Raw Avro (no transformation)

### Folder: `spark_jobs/bronze/`
- **Input**: Kafka topic `crypto-trades` (Avro messages)
- **Output**: S3 `s3://crypto-lake/bronze/` (Avro files, partitioned by date/hour)
- **Technology**: PySpark Structured Streaming, Kafka connector, S3 connector

### File chính
| File | Mục đích |
|------|----------|
| `bronze_job.py` | Main Bronze job - readStream from Kafka → writeStream to S3 |
| `bronze_config.py` | Configuration: Kafka broker, S3 paths, checkpoints |
| `spark_utils.py` | Helper functions (schema loading, path creation) |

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
S3 location:
s3://crypto-lake/bronze/
├── symbol=BTCUSDT/
│   ├── date=2024-01-15/
│   │   ├── hour=10/part-*.avro
│   │   └── hour=11/part-*.avro
└── symbol=ETHUSDT/
    ├── date=2024-01-15/
    │   └── hour=10/part-*.avro
```

### Checklist
- [ ] Viết `spark_jobs/bronze/bronze_job.py`
- [ ] Viết `spark_jobs/bronze/bronze_config.py`
- [ ] Viết `spark_jobs/spark_utils.py` (shared utilities)
- [ ] Test: Run bronze job with local Kafka/MinIO
- [ ] Verify: Check S3 folder structure

---

## 📊 Phase 3: SILVER LAYER - Data Cleaning

### Mục tiêu
S3 Bronze (raw Avro) → Spark Batch Job → S3 Silver (Delta Lake format, cleaned)

### Folder: `spark_jobs/silver/`
- **Input**: S3 Bronze Avro files
- **Output**: S3 `s3://crypto-lake/silver/` (Delta Lake, partitioned by symbol)
- **Technology**: PySpark (batch), Delta Lake, data quality checks

### File chính
| File | Mục đích |
|------|----------|
| `silver_job.py` | Main Silver job - read Bronze → transform → write Silver |
| `data_quality.py` | Data validation: nulls, negative prices, duplicates |
| `transformations.py` | Data transforms: type casting, timestamp conversion |

### Data Transformations
```
S3 Bronze (Avro)
  {symbol, price: "123.45", quantity: "1.5", trade_time: 1234567890}
        ↓
1. Deserialize Avro
        ↓
2. Type casting:
   - price: string → double
   - quantity: string → double
   - trade_time: long (epoch ms) → timestamp
        ↓
3. Data quality checks:
   - Filter: price > 0
   - Filter: quantity > 0
   - Drop nulls
        ↓
4. Deduplication:
   - dropDuplicates by trade_id
        ↓
S3 Silver (Delta Lake)
├── symbol=BTCUSDT/
│   ├── _delta_log/
│   ├── part-001.parquet
│   └── part-002.parquet
```

### Checklist
- [ ] Viết `spark_jobs/silver/silver_job.py`
- [ ] Viết `spark_jobs/silver/data_quality.py`
- [ ] Viết `spark_jobs/silver/transformations.py`
- [ ] Test: Run silver job on Bronze data from Phase 2
- [ ] Verify: Check Delta Lake _delta_log/ structure

---

## 📊 Phase 4: GOLD LAYER - Business Aggregation

### Mục tiêu
S3 Silver (Delta) → Spark Structured Streaming → Azure Synapse / Azure SQL (OHLCV + Moving Avg)

### Folder: `spark_jobs/gold/`
- **Input**: S3 Silver Delta Lake files
- **Output**: Azure Synapse / Azure SQL tables (ohlcv_1m, ohlcv_5m)
- **Technology**: PySpark Structured Streaming, Window functions, Watermark

### File chính
| File | Mục đích |
|------|----------|
| `gold_job.py` | Main Gold job - read Silver stream → aggregate → write Azure Synapse / SQL |
| `aggregations.py` | OHLCV calculation: Open, High, Low, Close, Volume |
| `moving_average.py` | MA7, MA20 calculation using window functions |

### Data Aggregation
```
S3 Silver (Delta Lake)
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
5. writeStream to Azure Synapse / SQL
        ↓
Azure SQL tables:
- crypto_gold.ohlcv_1m
  {timestamp, symbol, open, high, low, close, volume, ma7, ma20}
- crypto_gold.ohlcv_5m
  {timestamp, symbol, open, high, low, close, volume, ma7, ma20}
```

### Checklist
- [ ] Viết `spark_jobs/gold/gold_job.py`
- [ ] Viết `spark_jobs/gold/aggregations.py`
- [ ] Viết `spark_jobs/gold/moving_average.py`
- [ ] Setup Azure Synapse / SQL Database
- [ ] Create service principal with database access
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
Tự động hóa tạo AWS S3 + Azure SQL bằng Terraform (IaC)

### Folder: `infrastructure/terraform/`
- **Input**: Terraform configuration files
- **Output**: Deployed AWS S3 + Azure SQL resources
- **Technology**: Terraform, AWS provider, AzureRM provider

### Files
| File | Mục đích |
|------|----------|
| `main.tf` | Provider config, module calls |
| `variables.tf` | Input variables (AWS account, Azure tenant/subscription, regions) |
| `outputs.tf` | Output values (S3 bucket URL, Azure SQL server name) |
| `terraform.tfvars.example` | Example variable values |
| `aws/s3.tf` | S3 bucket, versioning, lifecycle policy |
| `aws/iam.tf` | IAM role, policy for Spark access |
| `azure/mssql.tf` | SQL database, tables, schemas |
| `azure/service_principal.tf` | Service principal for Spark |

### Resources to Create

#### AWS
- S3 bucket: `crypto-lake`
  - versioning enabled
  - lifecycle policy: delete old versions after 90 days
- Folders: bronze/, silver/, _checkpoints/
- IAM Role: `spark-s3-access-role`
- IAM Policy: GetObject, PutObject, ListBucket

#### Azure
- SQL Database: `crypto_gold`
- SQL Tables:
  - `ohlcv_1m` with schema (timestamp, symbol, open, high, low, close, volume, ma7, ma20)
  - `ohlcv_5m` with schema
- Service Principal: `spark-db-writer`
- RBAC Assignment: Contributor / SQL Writer role

### Checklist
- [ ] Setup AWS account + credentials
- [ ] Setup Azure account + credentials
- [ ] Viết `infrastructure/terraform/main.tf`
- [ ] Viết `infrastructure/terraform/variables.tf`
- [ ] Viết `infrastructure/terraform/outputs.tf`
- [ ] Viết `infrastructure/terraform/aws/s3.tf`
- [ ] Viết `infrastructure/terraform/aws/iam.tf`
- [ ] Viết `infrastructure/terraform/azure/mssql.tf`
- [ ] Viết `infrastructure/terraform/azure/service_principal.tf`
- [ ] Run `terraform init`
- [ ] Run `terraform plan` (review changes)
- [ ] Run `terraform apply` (deploy to cloud)
- [ ] Verify: Check AWS S3 console + Azure Portal (SQL Database)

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
# - hadoop-aws (S3 connector)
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
  minio:
    image: minio/minio:latest  # Local S3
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
