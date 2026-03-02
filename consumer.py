import json
from confluent_kafka import Consumer, KafkaError
from pymongo import MongoClient

# MongoDB Connection Configuration
# Connecting to the local MongoDB instance started via Docker Compose
mongo_client = MongoClient('mongodb://admin:password@localhost:27017/')
db = mongo_client['indian_market_db']
collection = db['realtime_ticks']

# Kafka Consumer Configuration
# 'bootstrap.servers': Kafka broker address
# 'group.id': Consumer group ID (helps in load balancing and offset management)
# 'auto.offset.reset': Start reading from the earliest available message if no offset is committed
conf = {
    'bootstrap.servers': '127.0.0.1:9092',
    'group.id': 'python-stock-consumer-group',
    'auto.offset.reset': 'earliest'
}

# Initialize Kafka Consumer
consumer = Consumer(conf)
topic_name = 'indian_equities_stream'

# Subscribe to the market data topic
consumer.subscribe([topic_name])

print(f"Starting the consumer and listening to the topic: {topic_name} and waiting for messages .....")

try:
    while True:
        # Poll Kafka for new messages (1 second timeout)
        msg = consumer.poll(timeout = 1.0)
        
        if msg is None:
            # No message received within timeout
            continue
            
        if msg.error():
            # Handle Kafka errors
            if msg.error().code() == KafkaError._PARTITION_EOF:
                # End of partition event (not a critical error)
                continue
            else:
                print(f"There is some error in the consumer: {msg.error()}")
                break

        # Decode the JSON message from UTF-8
        record_value = msg.value().decode('utf-8')
        tick_data = json.loads(record_value)
        
        # Enrich the data with Kafka metadata for traceability
        tick_data['kafka_partition'] = msg.partition()
        tick_data['kafka_offset'] = msg.offset()

        # Insert the enriched tick data into MongoDB
        insert_result = collection.insert_one(tick_data)
        print(f"Stored {tick_data['symbol']} @ ₹{tick_data['price']} | Mongo ID: {insert_result.inserted_id}")

except KeyboardInterrupt:
    print("\nStopping consumer due to keyboard interrupt...!!!")

finally:
    # Gracefully close connections
    consumer.close()
    mongo_client.close()
    print("The consumer has closed successfully!!!")