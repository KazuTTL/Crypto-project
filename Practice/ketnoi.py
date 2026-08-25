import asyncio
import websockets
import json
from confluent_kafka import Producer

# 1. Cấu hình Kafka Producer kết nối tới Kafka Broker (localhost:9092)
kafka_config = {
    'bootstrap.servers': 'localhost:9092',
    'client.id': 'practice-producer'
}

producer = Producer(kafka_config)

# Callback để kiểm tra trạng thái gửi tin nhắn
def delivery_report(err, msg):
    if err is not None:
        print(f"❌ Gửi tin nhắn thất bại: {err}")
    else:
        # msg.topic() là tên topic, msg.partition() là partition được chọn
        print(f"🚀 [Kafka] Đã gửi tới topic {msg.topic()} [Partition {msg.partition()}]")

async def binance_client():
    url = "wss://stream.binance.com:9443/ws/btcusdt@aggTrade"
    
    print("Đang gõ cửa xin kết nối với Binance...")
    
    # 2. Thực hiện "Bắt tay" kết nối
    async with websockets.connect(url) as websocket:
        print("✅ Kết nối thành công! Bắt đầu hứng dữ liệu và đẩy vào Kafka...\n")
        print("-" * 50)
        
        # 3. Vòng lặp vô chậm: Cứ ngồi trực ở đó, có data là xử lý ngay
        while True:
            # await: "Đứng đây đợi nhé, khi nào Binance ném data về thì mới chạy tiếp"
            message = await websocket.recv() 
            
            # Binance gửi về 1 chuỗi văn bản JSON, ta dùng json.loads để biến nó thành Dictionary quen thuộc của Python
            data = json.loads(message)
            
            # Bóc tách Dictionary để lấy các thông tin quan trọng
            symbol = data['s']      # Tên đồng coin
            price = data['p']       # Mức giá khớp lệnh
            quantity = data['q']    # Số lượng giao dịch
            
            # In ra màn hình để kiểm tra
            print(f"💰 [{symbol}] Có giao dịch mới! Giá: {price} USD | Số lượng: {quantity}")
            
            try:
                # 4. Gửi dữ liệu thô (chuỗi JSON ban đầu) vào Kafka topic 'binance-raw'
                # Sử dụng key là symbol (BTCUSDT) để các giao dịch của cùng 1 coin đi vào cùng 1 partition
                producer.produce(
                    topic='binance-raw',
                    key=symbol.encode('utf-8'),
                    value=message.encode('utf-8'),
                    on_delivery=delivery_report
                )
                # poll(0) để kích hoạt các callback (on_delivery) chạy bất đồng bộ mà không block code chính
                producer.poll(0)
            except Exception as e:
                print(f"❌ Lỗi khi gửi sang Kafka: {e}")

# Dòng lệnh khởi động hệ thống "trực tổng đài"
if __name__ == "__main__":
    try:
        asyncio.run(binance_client())
    except KeyboardInterrupt:
        print("\n Đang dọn dẹp và dừng Client...")
    finally:
        # Đảm bảo tất cả tin nhắn còn lại trong hàng đợi (buffer) được gửi đi trước khi tắt hẳn
        producer.flush(timeout=5.0)
        print(" Đã tắt Client!")
