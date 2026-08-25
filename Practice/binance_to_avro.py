from Phase_1_Data_ingestion import binance_producer
import asyncio
import websockets
import json
import fastavro
import os

# --- BƯỚC 1: ĐỊNH NGHĨA AVRO SCHEMA ---
# Schema đóng vai trò như một "bản thiết kế", quy định rõ Avro file sẽ chứa những trường dữ liệu nào, kiểu dữ liệu là gì.
TRADE_SCHEMA = {
    'doc': 'Binance Trade Stream Data',
    'name': 'BinanceTrade',
    'type': 'record',
    'fields': [
        {'name': 'symbol', 'type': 'string'},          # Cặp giao dịch (VD: BTCUSDT)
        {'name': 'price', 'type': 'float'},            # Giá giao dịch
        {'name': 'quantity', 'type': 'float'},         # Khối lượng giao dịch
        {'name': 'trade_time', 'type': 'long'},        # Thời gian giao dịch (Timestamp)
        {'name': 'is_market_maker', 'type': 'boolean'} # Lệnh có phải do market maker tạo không?
    ]
}
parsed_schema = fastavro.parse_schema(TRADE_SCHEMA)

# --- BƯỚC 2: HÀM CHUYỂN ĐỔI DỮ LIỆU (DATA MAPPING) ---
def transform_binance_data(raw_data):
    """
    Chuyển đổi JSON thô từ Binance thành Dictionary khớp với Avro Schema.
    """
    return {
        'symbol': raw_data['s'],                # 's' là Symbol
        'price': float(raw_data['p']),          # 'p' là Price (Binance trả về string, cần ép kiểu float)
        'quantity': float(raw_data['q']),       # 'q' là Quantity (Cần ép kiểu float)
        'trade_time': raw_data['T'],            # 'T' là Trade time
        'is_market_maker': raw_data['m']        # 'm' là Is market maker
    }

# --- BƯỚC 3: KẾT NỐI WEBSOCKET VÀ LƯU AVRO ---
async def listen_and_save_trades():
    # Keyword 1: Endpoint
    # Phân tích URL: 'stream.binance.com' là server, '9443' là cổng.
    # Phần '/ws/btcusdt@trade/ethusdt@trade' là cấu trúc đăng ký nhận luồng trade của BTC và ETH.
    url = "wss://stream.binance.com:9443/ws/btcusdt@trade/ethusdt@trade"
    
    file_name = 'binance_trades.avro'
    batch_size = 5  # Gom 5 giao dịch lại rồi mới ghi vào file 1 lần để tối ưu hiệu suất
    buffer = []

    print(f"Đang kết nối tới Binance WebSocket...")
    
    async with websockets.connect(url) as websocket:
        print("Kết nối thành công! Đang chờ dữ liệu...\n")
        
        try:
            while True:
                # Chờ và nhận tin nhắn từ WebSocket
                message = await websocket.recv()
                raw_data = json.loads(message)
                
                # Chuyển đổi dữ liệu
                transformed_record = transform_binance_data(raw_data)
                buffer.append(transformed_record)
                
                print(f"Đã nhận: {transformed_record['symbol']} | Giá: {transformed_record['price']}")

                # Khi buffer đủ số lượng (batch_size), tiến hành ghi vào file Avro
                if len(buffer) >= batch_size:
                    # Keyword 2: Chế độ ghi file
                    # Dùng 'a+b' (append + binary) nếu file đã tồn tại, hoặc 'wb' nếu tạo mới
                    mode = 'a+b' if os.path.exists(file_name) else 'wb'
                    
                    with open(file_name, mode) as out_file:
                        if mode == 'wb':
                            # Lần đầu tiên ghi: cần ghi kèm Header (Schema)
                            fastavro.writer(out_file, parsed_schema, buffer)
                        else:
                            # Các lần sau: chỉ cần nối (append) dữ liệu vào, không cần ghi lại Schema
                            fastavro.writer(out_file, parsed_schema, buffer)
                    
                    print(f"---> Đã lưu {len(buffer)} bản ghi vào {file_name}")
                    buffer.clear() # Xóa buffer để hứng đợt dữ liệu mới

        except websockets.exceptions.ConnectionClosed:
            print("Kết nối WebSocket đã bị đóng.")
        except Exception as e:
            print(f"Có lỗi xảy ra: {e}")

# --- KHỞI CHẠY CHƯƠNG TRÌNH ---
if __name__ == "__main__":
    try:
        # Sử dụng asyncio để chạy hàm bất đồng bộ (async function)
        asyncio.run(listen_and_save_trades())
    except KeyboardInterrupt:
        print("\n Đang dọn dẹp và dừng Client...")
    finally:
        # Đảm bảo tất cả tin nhắn còn lại trong hàng đợi (buffer) được gửi đi trước khi tắt hẳn
        print(" Đã tắt Client!")