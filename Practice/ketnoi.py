import asyncio
import websockets
import json

# Khai báo một hàm "bất đồng bộ" bằng chữ 'async' ở đầu
async def binance_client():
    # 1. Khai báo địa chỉ luồng dữ liệu của Binance (Ví dụ: giá Bitcoin)
    url = "wss://stream.binance.com:9443/ws/btcusdt@aggTrade"
    
    print("Đang gõ cửa xin kết nối với Binance...")
    
    # 2. Thực hiện "Bắt tay" kết nối
    async with websockets.connect(url) as websocket:
        print("✅ Kết nối thành công! Bắt đầu hứng dữ liệu...\n")
        print("-" * 40)
        
        # 3. Vòng lặp vô tận: Cứ ngồi trực ở đó, có data là xử lý ngay
        while True:
            # await: "Đứng đây đợi nhé, khi nào Binance ném data về thì mới chạy tiếp"
            message = await websocket.recv() 
            
            # Binance gửi về 1 chuỗi văn bản JSON, ta dùng json.loads để biến 
            # nó thành Dictionary quen thuộc của Python
            data = json.loads(message)
            
            # Bóc tách Dictionary để lấy các thông tin quan trọng
            symbol = data['s']      # Tên đồng coin
            price = data['p']       # Mức giá khớp lệnh
            quantity = data['q']    # Số lượng giao dịch
            
            # In ra màn hình để kiểm tra
            print(f"💰 [{symbol}] Có giao dịch mới! Giá: {price} USD | Số lượng: {quantity}")

# Dòng lệnh khởi động hệ thống "trực tổng đài"
if __name__ == "__main__":
    try:
        # Chạy hàm bất đồng bộ
        asyncio.run(binance_client())
    except KeyboardInterrupt:
        print("\n Đã tắt Client!")