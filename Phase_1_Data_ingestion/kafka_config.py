import os
from dotenv import load_dotenv

# Load environment variables from .env file
load_dotenv()

def get_kafka_producer_config():
    """
    Returns the configuration dictionary for confluent_kafka.Producer
    """
    bootstrap_servers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    
    config = {
        'bootstrap.servers': bootstrap_servers,
        'client.id': 'binance-producer',
        
        # Reliability & Durability configurations
        'acks': 'all',  # Wait for all replicas to acknowledge the message
        'retries': 5,
        'retry.backoff.ms': 1000,
        
        # Throughput & Batching configurations (optimize for high-frequency stream)
        'compression.type': 'snappy',
        'linger.ms': 50,  # Wait up to 50ms to batch messages
        'batch.num.messages': 500,  # Batch up to 500 messages
        
        # Handle connection issues
        'socket.timeout.ms': 60000,
    }
    
    return config

def get_producer_settings():
    """
    Returns non-Kafka settings such as Topic and Coins list
    """
    coins_raw = os.getenv("BINANCE_COINS", "btcusdt,ethusdt,solusdt")
    coins_list = [coin.strip().lower() for coin in coins_raw.split(",") if coin.strip()]
    
    schema_path = os.getenv("AVRO_SCHEMA_PATH", "schemas/trade_schema.avsc")
    
    # Su dung duong dan tuong doi neu co
    if not os.path.isabs(schema_path):
        if os.path.exists(schema_path):
            pass
        elif os.path.exists(os.path.join("Phase_1_Data_ingestion", schema_path)):
            schema_path = os.path.join("Phase_1_Data_ingestion", schema_path)
        elif os.path.exists(os.path.join("..", schema_path)):
            schema_path = os.path.join("..", schema_path)
        else:
            # Fallback ve mac dinh dang tuong doi
            schema_path = "schemas/trade_schema.avsc"
            
    return {
        'topic': os.getenv("KAFKA_TOPIC", "crypto-trades"),
        'coins': coins_list,
        'schema_path': schema_path
    }
