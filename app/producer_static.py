from kafka import KafkaProducer
from utils import KAFKA_BROKER, TOPIC_RAW

if __name__ == "__main__":
    p = KafkaProducer(bootstrap_servers=KAFKA_BROKER)
    p.send(TOPIC_RAW, b'{"msg": "Hello Kafka"}')
    p.flush()
    print("Sent Hello Kafka to", TOPIC_RAW)
