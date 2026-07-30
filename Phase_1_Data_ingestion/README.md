# Tài liệu Phase 1 - Data Ingestion (Thu thập dữ liệu)

Tài liệu này tóm tắt toàn bộ luồng hoạt động, chi tiết các tệp tin, các hàm và công dụng của chúng, cũng như các kiến thức và công nghệ cốt lõi được áp dụng trong Phase 1.

---

## 1. Mục tiêu
Thu thập thông tin giao dịch crypto thời gian thực (Real-time Trades) từ Binance WebSocket, đóng gói dữ liệu theo chuẩn nhị phân Avro và đẩy tin nhắn đến Kafka broker để các phase sau (Spark/Data Lake) tiêu thụ.

---

## 2. Công nghệ và Thư viện sử dụng
* Python 3.9+
* asyncio & websockets: Thư viện hỗ trợ kết nối, duy trì websocket bất đồng bộ với hiệu năng cao, không gây chặn luồng (blocking).
* confluent-kafka: Thư viện Python client kết nối tới Kafka được tối ưu hóa dựa trên thư viện librdkafka viết bằng C.
* fastavro: Hỗ trợ đọc và ghi dữ liệu theo chuẩn Avro với hiệu năng cao.
* python-dotenv: Nạp các biến môi trường từ tệp `.env` phục vụ cho việc cấu hình linh hoạt.

---

## 3. Luồng dữ liệu (Data Flow)

Luồng xử lý đi qua các bước sau:

1. Binance WebSocket: Đẩy các sự kiện giao dịch dưới dạng chuỗi JSON thời gian thực.
2. binance_producer.py: Kết nối tới WebSocket, lắng nghe tin nhắn đổ về.
3. Transform & Validate: Trích xuất các trường cần thiết và ánh xạ (map) lại sang định dạng phù hợp với Avro schema.
4. Avro Serialization: Mã hóa dữ liệu thành chuỗi bytes nhị phân nhỏ gọn nhờ vào tệp schema bản thiết kế.
5. Kafka Producer: Đưa bytes đã mã hóa vào hàng đợi gom lô (batch), sau đó dùng thuật toán Snappy để nén toàn bộ batch trước khi gửi qua mạng vào Kafka Topic `crypto-trades`.

---

## 4. Chi tiết các tệp tin trong thư mục

### Phase_1_Data_ingestion/
* `requirements.txt`: Khai báo các thư viện Python phụ thuộc cần cài đặt.
* `.env` và `.env.example`: Chứa các biến cấu hình môi trường (địa chỉ broker Kafka, danh sách coin, topic...).
* `kafka_config.py`: Tệp phụ trách cấu hình và các thông số kết nối Kafka.
* `binance_producer.py`: Client chính thu thập và đẩy dữ liệu sang Kafka.
* `test_consumer.py`: Client phụ dùng để đọc thử dữ liệu từ Kafka, phục vụ cho mục đích kiểm thử và gỡ lỗi (debug).
* `README.md`: Tệp tài liệu này.

### Thư mục dùng chung liên quan:
* `schemas/trade_schema.avsc`: Khai báo cấu trúc dữ liệu chuẩn mà cả Producer và Consumer phải tuân thủ.

---

## 5. Chi tiết các hàm và Công dụng

### Trong tệp kafka_config.py

* `get_kafka_producer_config()`:
  Trả về dictionary cấu hình cho Producer của `confluent_kafka`. Các thông số cấu hình quan trọng bao gồm:
  * `bootstrap.servers`: Các địa chỉ endpoints của Kafka cluster.
  * `client.id`: Định danh ứng dụng để giám sát trên Kafka Broker.
  * `acks`: Đặt là 'all' để đảm bảo tất cả bản sao lưu (replicas) đều xác nhận đã ghi nhận tin nhắn thành công nhằm ngăn chặn mất dữ liệu.
  * `retries` & `retry.backoff.ms`: Tự động gửi lại tối đa 5 lần, mỗi lần cách nhau 1000ms nếu gặp lỗi kết nối tạm thời.
  * `compression.type`: Thiết lập bằng 'snappy' để nén dữ liệu theo lô.
  * `linger.ms` (50ms) & `batch.num.messages` (500): Thời gian và số lượng tối đa để gom các tin nhắn riêng lẻ vào một lô trước khi gửi, giúp tối ưu hóa thông lượng (throughput).
  
* `get_producer_settings()`:
  Trả về các cấu hình không thuộc về riêng Kafka, ví dụ như danh sách các đồng coin muốn đăng ký stream từ tệp `.env`, hay đường dẫn tới tệp Avro schema.

### Trong tệp binance_producer.py

* `__init__()`:
  Khởi tạo các thông số cấu hình, tải và phân tích Avro schema, đồng thời khởi tạo đối tượng Kafka `Producer` và thiết lập các công cụ kiểm soát đồng bộ.
  
* `_load_avro_schema()`:
  Đọc tệp `trade_schema.avsc` và biên dịch sang cấu trúc schema phục vụ cho việc mã hóa sau đó.
  
* `_delivery_report(err, msg)`:
  Hàm callback được kích hoạt tự động bởi Kafka Producer sau khi một tin nhắn được gửi sang Broker thành công (để cập nhật log) hoặc thất bại (để ghi nhận lỗi).
  
* `_serialize_avro(record)`:
  Mã hóa một Python dictionary dữ liệu thành chuỗi byte nhị phân theo chuẩn Avro không kèm theo schema header (schemaless).
  
* `build_websocket_url()`:
  Xây dựng đường dẫn URL phục vụ đăng ký WebSocket của Binance cho nhiều đồng coin đồng thời (Combined Streams).
  
* `transform_data(raw_data)`:
  Chuyển đổi, làm sạch dữ liệu thời gian thực dạng JSON thô từ Binance sang định dạng thông tin giao dịch chuẩn xác phù hợp với cấu trúc Avro.
  
* `process_and_send(message)`:
  Hàm đồng bộ phụ trách phân tích tin nhắn thô thành JSON, biến đổi cấu trúc thông qua `transform_data`, mã hóa thành bytes nhị phân bằng `_serialize_avro` và đẩy tin nhắn đó vào Kafka Topic bằng hàm `producer.produce()`.
  
* `process_send_task(message)`:
  Hàm đệm (wrapper) trung gian gọi hàm `process_and_send()`. Đây là điểm cho phép mở rộng chuyển sang chạy đa luồng hoặc ThreadPool sau này nếu lượng dữ liệu quá lớn để tránh chặn luồng chính của asyncio.
  
* `run()`:
  Vòng lặp bất đồng bộ chính kết nối đến WebSocket. Lắng nghe tin nhắn mới và tự động kết nối lại bằng cơ chế lùi bước lũy thừa (Exponential Backoff) nếu gặp sự cố mất kết nối.
  
* `stop()`:
  Yêu cầu dừng chương trình một cách an toàn (graceful shutdown), gọi hàm `flush()` của Producer để đảm bảo tất cả các tin nhắn còn kẹt lại trong bộ đệm đều được gửi đi trước khi tắt ứng dụng hoàn toàn.

---

## 6. Các kiến thức cốt lõi cần lưu ý

### Avro Serialization
Avro là định dạng mã hóa nhị phân rất nhỏ gọn vì không cần ghi kèm thông tin tên các trường trong từng tin nhắn gửi đi như JSON. Nó giúp tối ưu hóa dung lượng băng thông khi truyền tải luồng dữ liệu lớn.

### Nén dữ liệu (Snappy Compression)
Khi Producer gom các tin nhắn Avro vào một lô (Batch), thuật toán Snappy sẽ tiến hành nén toàn bộ lô đó lại. Vì các tin nhắn trong cùng một lô thường có dạng dữ liệu rất giống nhau (cùng tên coin, chuỗi thời gian gần giống nhau...), tỉ lệ nén sẽ đạt hiệu quả cực kỳ cao với chi phí CPU rất thấp.

### Cơ chế Exponential Backoff
Khi bị rớt kết nối WebSocket, ứng dụng không lập tức kết nối lại liên tục để tránh gây quá tải cho máy chủ hoặc bị chặn IP (IP ban). Thay vào đó, thời gian chờ giữa mỗi lần thử kết nối lại sẽ tăng lên gấp đôi (1s -> 2s -> 4s -> ... đến tối đa 60s) để hệ thống tự phục hồi.
