import json
import time
import random
from datetime import datetime
from confluent_kafka import Producer


conf = {
    'bootstrap.servers': '127.0.0.1:9092',
    'client.id': 'indian-equity-producer'
}

producer = Producer(conf)
topic_name = 'indian_equities_stream'

stocks = {
    'RELIANCE.NS': 2950.00,
    'TCS.NS': 4100.00,
    'HDFCBANK.NS': 1450.00,
    'INFY.NS': 1680.00,
    'TATAMOTORS.NS': 980.00
}

def delivery_report(err,msg):
    if err is not None:
        print(f"Message delivery failed: {err.name()} (Code: {err.code()})")
    else:
        print(f"Message delivered to {msg.topic()} [{msg.partition()}]")
    
def generate_tick():
    symbol = random.choice(list(stocks.keys()))
    movement = random.uniform(-0.005,0.005)
    stocks[symbol] = round(stocks[symbol] * (1 + movement),2)
    volume = random.randint(10,500)
    return {
        'symbol': symbol,
        'price': stocks[symbol],
        'volume': volume,
        'timestamp': datetime.utcnow().isoformat() + "Z"
    }

print(f"Starting Producer and publishing to topic: {topic_name}")
try:
    while True:
        tick_data = generate_tick()
        json_payload = json.dumps(tick_data).encode('utf-8')
        producer.produce(
            topic = topic_name,
            key = tick_data['symbol'].encode('utf-8'),
            value = json_payload,
            callback = delivery_report
        )

        producer.poll(0)
        time.sleep(1)
except KeyboardInterrupt:
    print("\nStoping the producer due to keyboard interrupt !!")

finally:
    print("Flusing any remaining records !!")
    producer.flush()
    print("Producer is not closed !!")