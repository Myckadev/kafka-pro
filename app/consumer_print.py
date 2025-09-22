import sys
from kafka import KafkaConsumer
from utils import KAFKA_BROKER

if __name__ == "__main__":
    if len(sys.argv) < 2:
        print("Usage: python consumer_print.py <topic>")
        exit(1)
    topic = sys.argv[1]
    cons = KafkaConsumer(
        topic, bootstrap_servers=KAFKA_BROKER, auto_offset_reset="earliest"
    )
    for m in cons:
        print(m.value.decode("utf-8"))
