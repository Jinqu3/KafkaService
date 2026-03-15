import os

PRODUCER_CONFIG = {
    'bootstrap.servers': os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'kafka:9092'),
    'client.id': 'docker-producer-service',
    'acks': 'all',
    'retries': 3,
}

TOPIC_NAME = os.getenv('KAFKA_TOPIC', 'user-events')
SEND_INTERVAL = float(os.getenv('PRODUCER_INTERVAL', '0.5'))