import json
import time
import random
from datetime import datetime
from confluent_kafka import Producer

# Kafka Configuration
# 'bootstrap.servers': Address of the Kafka broker(s)
# 'client.id': Unique identifier for this producer instance
conf = {
    'bootstrap.servers': '127.0.0.1:9092',
    'client.id': 'indian-equity-producer'
}

# Initialize Kafka Producer
producer = Producer(conf)
topic_name = 'indian_equities_stream'

# Initial prices for simulated Indian stocks (NSE symbols)
stocks = {
    'RELIANCE.NS': 2950.00,
    'TCS.NS': 4100.00,
    'HDFCBANK.NS': 1450.00,
    'INFY.NS': 1680.00,
    'TATAMOTORS.NS': 980.00
}

def delivery_report(err, msg):
    """
    Callback function called once for each message produced to indicate delivery result.
    Triggered by poll() or flush().
    """
    if err is not None:
        print(f"Message delivery failed: {err.name()} (Code: {err.code()})")
    else:
        print(f"Message delivered to {msg.topic()} [{msg.partition()}]")
    
def generate_tick():
    """
    Simulates a single stock market 'tick' by randomly choosing a stock
     and applying a small price movement (-0.5% to +0.5%).
    """
    symbol = random.choice(list(stocks.keys()))
    movement = random.uniform(-0.005, 0.005)
    stocks[symbol] = round(stocks[symbol] * (1 + movement), 2)
    volume = random.randint(10, 500)
    
    return {
        'symbol': symbol,
        'price': stocks[symbol],
        'volume': volume,
        'timestamp': datetime.utcnow().isoformat() + "Z" # ISO 8601 format with UTC indicator
    }

print(f"Starting Producer and publishing to topic: {topic_name}")

try:
    while True:
        # Generate new synthetic tick data
        tick_data = generate_tick()
        
        # Serialize the tick data to JSON and encode as UTF-8
        json_payload = json.dumps(tick_data).encode('utf-8')
        
        # Produce message to Kafka
        # key: Used for partitioning; messages with same key go to same partition
        # value: The actual message payload
        # callback: Function to handle delivery confirmation
        producer.produce(
            topic = topic_name,
            key = tick_data['symbol'].encode('utf-8'),
            value = json_payload,
            callback = delivery_report
        )

        # Serve delivery reports from previous produce() calls
        producer.poll(0)
        
        # Wait 1 second before generating the next tick
        time.sleep(1)

except KeyboardInterrupt:
    print("\nStopping the producer due to keyboard interrupt !!")

finally:
    # Ensure all buffered messages are sent before exiting
    print("Flushing any remaining records !!")
    producer.flush()
    print("Producer is now closed !!")