import asyncio
import json
import websockets

# Giả sử bạn giữ nguyên hàm transform_data đã chạy được hôm trước ở đây
def transform_data(raw_data):
    data = raw_data.get("data", raw_data)
    if "s" not in data: return None
    return {"symbol": data["s"], "price": float(data["p"]), "quantity": float(data["q"])}

async def test_websocket():
    # Tạo url cho btc và eth
    url = "wss://stream.binance.com:9443/stream?streams=btcusdt@trade/ethusdt@trade"
    
    print("Đang kết nối thẳng tới Binance...")
    async with websockets.connect(url) as ws:
        print("Kết nối thành công! Đang hứng dữ liệu (Bấm Ctrl+C để dừng)...")
        for _ in range(10): # Thử hứng 10 tin nhắn đầu tiên
            message = await ws.recv()
            raw_data = json.loads(message)
            gọt_giũa = transform_data(raw_data)
            print(f"Tin nhắn số {_} | Dữ liệu nhận được:", gọt_giũa)

# Chạy loop bất đồng bộ
asyncio.run(test_websocket())