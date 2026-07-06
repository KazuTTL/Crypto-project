import os
import sys
import pytest

# Add Phase_1_Data_ingestion to python path so we can import modules
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '../../Phase_1_Data_ingestion')))

from binance_producer import BinanceKafkaProducer

@pytest.fixture
def producer():
    # Setup test env variables before initializing producer
    os.environ["KAFKA_BOOTSTRAP_SERVERS"] = "localhost:9092"
    os.environ["KAFKA_TOPIC"] = "crypto-trades"
    os.environ["BINANCE_COINS"] = "btcusdt,ethusdt"
    os.environ["AVRO_SCHEMA_PATH"] = os.path.abspath(os.path.join(os.path.dirname(__file__), '../../schemas/trade_schema.avsc'))
    
    # We mock confluent_kafka Producer by subclassing or patching it, but let's mock it inside init
    # To prevent confluent_kafka from actually connecting to a non-existent Kafka broker,
    # we can patch the confluent_kafka.Producer constructor in our test.
    return BinanceKafkaProducer()

def test_transform_data_direct_format(producer):
    # Binance raw trade data directly (no combined stream wrapper)
    raw_message = {
        "e": "trade",
        "E": 1672531199000,
        "s": "BTCUSDT",
        "t": 12345678,
        "p": "16500.50",
        "q": "0.015000",
        "b": 987654,
        "a": 876543,
        "T": 1672531199500,
        "m": True,
        "M": True
    }
    
    record = producer.transform_data(raw_message)
    
    assert record is not None
    assert record["symbol"] == "BTCUSDT"
    assert record["price"] == 16500.50
    assert record["quantity"] == 0.015
    assert record["trade_time"] == 1672531199500
    assert record["is_buyer_maker"] is True
    assert record["trade_id"] == 876543

def test_transform_data_combined_format(producer):
    # Binance raw trade data wrapped in combined stream format
    raw_message = {
        "stream": "ethusdt@trade",
        "data": {
            "e": "trade",
            "E": 1672531199000,
            "s": "ETHUSDT",
            "t": 12345679,
            "p": "1200.75",
            "q": "1.500000",
            "b": 987655,
            "a": 876544,
            "T": 1672531199600,
            "m": False,
            "M": True
        }
    }
    
    record = producer.transform_data(raw_message)
    
    assert record is not None
    assert record["symbol"] == "ETHUSDT"
    assert record["price"] == 1200.75
    assert record["quantity"] == 1.5
    assert record["trade_time"] == 1672531199600
    assert record["is_buyer_maker"] is False
    assert record["trade_id"] == 876544

def test_transform_data_invalid_message(producer):
    # Message that is not a trade event (e.g. subscribe confirmation)
    raw_message = {
        "result": None,
        "id": 1
    }
    
    record = producer.transform_data(raw_message)
    assert record is None

def test_serialize_avro(producer):
    record = {
        "symbol": "BTCUSDT",
        "price": 16500.50,
        "quantity": 0.015,
        "trade_time": 1672531199500,
        "is_buyer_maker": True,
        "trade_id": 876543
    }
    
    # Serialize to Avro binary bytes
    avro_bytes = producer._serialize_avro(record)
    assert isinstance(avro_bytes, bytes)
    assert len(avro_bytes) > 0
