import io
import json
import os
import sys
import logging
import fastavro
from confluent_kafka import Consumer, KafkaError

# Cau hinh logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    handlers=[logging.StreamHandler(sys.stdout)]
)
logger = logging.getLogger("test_consumer")

def load_avro_schema(schema_path):
    with open(schema_path, "r") as f:
        schema_json = json.load(f)
    return fastavro.parse_schema(schema_json)

def deserialize_avro(avro_bytes, schema):
    bytes_reader = io.BytesIO(avro_bytes)
    return fastavro.schemaless_reader(bytes_reader, schema)

def main():
    # Kafka Consumer Config
    conf = {
        'bootstrap.servers': 'localhost:9092',
        'group.id': 'test-group-reader',
        'auto.offset.reset': 'earliest'
    }
    
    consumer = Consumer(conf)
    consumer.subscribe(['crypto-trades'])
    
    # Load Schema bang duong dan tuong doi
    schema_path = "schemas/trade_schema.avsc"
    if not os.path.exists(schema_path):
        schema_path = os.path.join("..", "schemas", "trade_schema.avsc")
        
    try:
        parsed_schema = load_avro_schema(schema_path)
    except Exception as e:
        logger.error(f"Khong the tai Avro schema tu {schema_path}: {e}")
        return
    
    logger.info("Bat dau doc tin nhan tu Kafka...")
    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                else:
                    logger.error(f"Loi: {msg.error()}")
                    break
            
            # Giai ma Avro
            try:
                record = deserialize_avro(msg.value(), parsed_schema)
                logger.info(f"Nhan tin nhan: {record}")
            except Exception as e:
                logger.error(f"Loi giai ma Avro: {e}")
                
    except KeyboardInterrupt:
        pass
    finally:
        consumer.close()
        logger.info("Da dong consumer.")

if __name__ == "__main__":
    main()
