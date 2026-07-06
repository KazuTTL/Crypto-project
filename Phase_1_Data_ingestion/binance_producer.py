import asyncio
import io
import json
import os
import signal
import sys
import fastavro
import websockets
from confluent_kafka import Producer

# Import các hàm bổ trợ từ kafka_config
from kafka_config import get_kafka_producer_config, get_producer_settings

class BinanceKafkaProducer:
    def __init__(self):
        # Tải cấu hình
        self.kafka_config = get_kafka_producer_config()
        self.settings = get_producer_settings()
        
        self.topic = self.settings['topic']
        self.coins = self.settings['coins']
        self.schema_path = self.settings['schema_path']
        
        # Tải và parse Avro schema
        self.parsed_schema = self._load_avro_schema()
        
        # Khởi tạo Kafka Producer
        self.producer = Producer(self.kafka_config)
        
        # Khởi tạo Event để kiểm soát dừng bất đồng bộ
        self.shutdown_event = asyncio.Event()
        
        # Bộ đếm tin nhắn phục vụ cho việc ghi log
        self.message_counter = 0

    def _load_avro_schema(self):
        """
        Tải và parse Avro schema từ hệ thống tệp tin.
        """
        if not os.path.exists(self.schema_path):
            raise FileNotFoundError(f"Không tìm thấy file Avro schema tại: {self.schema_path}")
            
        print(f"Đang tải Avro schema từ: {self.schema_path}")
        with open(self.schema_path, "r") as f:
            schema_json = json.load(f)
        return fastavro.parse_schema(schema_json)

    def _delivery_report(self, err, msg):
        """
        Callback được kích hoạt khi tin nhắn được gửi thành công hoặc thất bại sang Kafka.
        """
        if err is not None:
            print(f"Gửi tin nhắn sang Kafka thất bại: {err}")
        else:
            self.message_counter += 1
            if self.message_counter % 100 == 0:
                print(f"Đã gửi thành công {self.message_counter} tin nhắn vào Kafka topic '{msg.topic()}'")

    def _serialize_avro(self, record):
        """
        Mã hóa một Python dict sang định dạng nhị phân Avro không kèm schema header.
        """
        bytes_writer = io.BytesIO()
        fastavro.schemaless_writer(bytes_writer, self.parsed_schema, record)
        return bytes_writer.getvalue()

    def build_websocket_url(self):
        """
        Xây dựng URL WebSocket Combined Streams của Binance để đăng ký nhiều coin cùng lúc.
        """
        streams = [f"{coin}@aggTrade" for coin in self.coins]
        streams_query = "/".join(streams)
        # Endpoint cho luồng dữ liệu kết hợp
        return f"wss://stream.binance.com:9443/stream?streams={streams_query}"

    def transform_data(self, raw_data):
        """
        Ánh xạ dữ liệu giao dịch JSON thô của Binance sang cấu trúc bản ghi Avro.
        Các trường dữ liệu giao dịch của Binance:
          s: Cặp giao dịch (VD: BTCUSDT)
          p: Giá giao dịch (dạng string, cần chuyển sang float)
          q: Khối lượng giao dịch (dạng string, cần chuyển sang float)
          T: Thời gian giao dịch (long epoch ms)
          m: Lệnh có phải do market maker bán không (boolean)
          a: ID giao dịch tổng hợp (long)
        """
        # Nếu dùng combined stream, Binance sẽ bọc payload trong tin nhắn có dạng {"stream": ..., "data": ...}
        data = raw_data.get("data", raw_data)
        
        # Kiểm tra xem đây có phải là sự kiện giao dịch (trade event) hay không (có chứa trường 's')
        if "s" not in data:
            return None
            
        return {
            "symbol": data["s"],
            "price": float(data["p"]),
            "quantity": float(data["q"]),
            "trade_time": int(data["T"]),
            "is_buyer_maker": bool(data["m"]),
            "trade_id": int(data["a"])
        }

    def process_and_send(self, message):
        """
        Parse tin nhắn thô, chuyển đổi cấu trúc, mã hóa sang Avro và gửi vào Kafka.
        """
        try:
            raw_data = json.loads(message)
            record = self.transform_data(raw_data)
            
            if record is None:
                return
                
            # Mã hóa sang mảng byte nhị phân Avro
            avro_bytes = self._serialize_avro(record)
            
            # Gửi sang Kafka với key=symbol để phân vùng dữ liệu theo từng đồng coin
            self.producer.produce(
                topic=self.topic,
                key=record["symbol"].encode("utf-8"),
                value=avro_bytes,
                on_delivery=self._delivery_report
            )
            
            # Kích hoạt kiểm tra và thực thi các callback của Kafka
            self.producer.poll(0)
            
        except Exception as e:
            print(f"Lỗi khi xử lý tin nhắn giao dịch: {e}")

    async def run(self):
        """
        Logic chạy chính với vòng lặp kết nối và tự động kết nối lại sử dụng exponential backoff.
        """
        reconnect_delay = 1
        max_reconnect_delay = 60
        url = self.build_websocket_url()
        
        print(f"Đang chạy producer cho các đồng: {self.coins}")
        
        while not self.shutdown_event.is_set():
            try:
                print(f"Đang kết nối tới Binance WebSocket: {url}")
                async with websockets.connect(url) as ws:
                    print("Kết nối WebSocket thành công!")
                    reconnect_delay = 1  # Reset lại thời gian chờ kết nối lại khi kết nối thành công
                    
                    while not self.shutdown_event.is_set():
                        try:
                            # Đặt timeout để định kỳ kiểm tra xem có yêu cầu tắt chương trình hay không
                            message = await asyncio.wait_for(ws.recv(), timeout=1.0)
                            self.process_send_task(message)
                        except asyncio.TimeoutError:
                            continue
                        except websockets.exceptions.ConnectionClosed:
                            print("Kết nối WebSocket đã bị đóng bởi server.")
                            break
            except Exception as e:
                print(f"Lỗi kết nối: {e}")
                
            if not self.shutdown_event.is_set():
                print(f"Sẽ kết nối lại sau {reconnect_delay} giây...")
                try:
                    await asyncio.sleep(reconnect_delay)
                except asyncio.CancelledError:
                    break
                reconnect_delay = min(reconnect_delay * 2, max_reconnect_delay)

    def process_send_task(self, message):
        """
        Wrapper tiện ích để gọi hàm xử lý đồng bộ.
        """
        self.process_and_send(message)

    def stop(self):
        """
        Yêu cầu dừng vòng lặp producer một cách an toàn.
        """
        print("Đang dừng Binance Kafka Producer...")
        self.shutdown_event.set()
        
        # Đẩy toàn bộ các tin nhắn còn sót lại trong bộ đệm gửi của Kafka
        print("Đang flush các tin nhắn còn lại trong bộ đệm gửi...")
        self.producer.flush(timeout=5.0)
        print("Đã dừng chương trình thành công.")

# Hàm hỗ trợ xử lý tín hiệu hệ thống (Signals)
def register_signals(producer_instance, loop):
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            # Lưu ý: Event loop trên Windows không hỗ trợ add_signal_handler trực tiếp trong một số cấu hình Python,
            # vì vậy ta bắt KeyboardInterrupt ở hàm main để dự phòng.
            loop.add_signal_handler(sig, producer_instance.stop)
        except NotImplementedError:
            # Dự phòng cho hệ điều hành Windows
            pass

async def main():
    producer = BinanceKafkaProducer()
    loop = asyncio.get_running_loop()
    register_signals(producer, loop)
    
    try:
        await producer.run()
    except asyncio.CancelledError:
        pass
    except KeyboardInterrupt:
        print("\nBắt được tín hiệu dừng KeyboardInterrupt.")
    finally:
        producer.stop()

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("Chương trình bị tắt bởi người dùng.")
        sys.exit(0)
