import os

CONSUMER_CONFIG = {
    'bootstrap.servers': os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'kafka:9092'),
    'group.id': os.getenv('KAFKA_GROUP_ID', 'python-consumer-group-1'),
    'auto.offset.reset': os.getenv('AUTO_OFFSET_RESET', 'earliest'),
    'enable.auto.commit': True,
    'auto.commit.interval.ms': 5000,
}

TOPIC_NAME = os.getenv('KAFKA_TOPIC', 'user-events')