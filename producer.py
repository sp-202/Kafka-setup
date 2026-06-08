import json
import time
import uuid
from datetime import datetime
from confluent_kafka import Producer

def delivery_report(err, msg):
    """
    Called once for each message produced to indicate delivery result.
    Triggered by poll() or flush().
    """
    if err is not None:
        print(f"Message delivery failed: {err}")
    else:
        print(f"Message delivered to {msg.topic()} [{msg.partition()}] at offset {msg.offset()}")

def produce_messages():
    # Producer configuration
    # See https://github.com/edenhill/librdkafka/blob/master/CONFIGURATION.md
    conf = {
        'bootstrap.servers': 'localhost:9092',
        'client.id': 'python-producer'
    }

    # Create Producer instance
    producer = Producer(conf)
    topic = 'test-topic'

    print(f"Starting to produce messages to topic '{topic}'...")
    print("Press Ctrl+C to stop.")

    try:
        while True:
            # Create a sample message
            message = {
                'id': str(uuid.uuid4()),
                'timestamp': datetime.utcnow().isoformat(),
                'status': 'active',
                'value': time.time()
            }
            
            # Convert dict to JSON string and encode as utf-8
            value = json.dumps(message).encode('utf-8')
            
            # Trigger any available delivery report callbacks from previous produce() calls
            producer.poll(0)

            # Asynchronously produce a message
            # The delivery report callback will be triggered from poll() above, or flush() below
            producer.produce(topic, value=value, callback=delivery_report)

            print(f"Produced message: {message}")
            time.sleep(2)  # Wait 2 seconds before sending the next message

    except KeyboardInterrupt:
        print("\nStopping producer...")
    finally:
        # Wait for any outstanding messages to be delivered and delivery report callbacks to be triggered
        print("Flushing messages...")
        producer.flush()
        print("Producer stopped.")

if __name__ == '__main__':
    produce_messages()
