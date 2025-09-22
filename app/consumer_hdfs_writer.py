import os, json, time, logging, requests
from kafka import KafkaConsumer
from kafka.consumer.subscription_state import ConsumerRebalanceListener

BROKER = os.getenv("KAFKA_BROKER", "kafka:9092")
TOPIC = os.getenv("TOPIC_TRANSFORMED", "weather_transformed")

GROUP_ID = os.getenv("CONSUMER_GROUP_ID", "hdfs-writer")

AUTO_OFFSET_RESET = "latest" if os.getenv("CONSUMER_FROM_BEGINNING", "0") != "1" else "earliest"

HDFS_NN = os.getenv("HDFS_NAMENODE", "http://namenode:9870")
BASE = os.getenv("HDFS_BASE_PATH", "/hdfs-data")
HDFS_USER = os.getenv("HDFS_USER", "hdfs")

COUNTRY = os.getenv("CITY_COUNTRY", "France")
CITY = os.getenv("CITY_NAME", "Paris")

OUT_DIR = f"{BASE}/{COUNTRY}/{CITY}/alerts"

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

def webhdfs_mkdirs(path: str):
    url = f"{HDFS_NN}/webhdfs/v1{path}?op=MKDIRS&user.name={HDFS_USER}"
    r = requests.put(url, timeout=5)
    if r.status_code not in (200, 201):
        logging.warning(f"MKDIRS {path} -> {r.status_code}: {r.text}")

def webhdfs_create_file(path: str, payload: str):
    u1 = f"{HDFS_NN}/webhdfs/v1{path}?op=CREATE&overwrite=true&user.name={HDFS_USER}"
    r1 = requests.put(u1, allow_redirects=False, timeout=5)
    if r1.status_code not in (307, 201):
        raise RuntimeError(f"CREATE step1 failed: {r1.status_code} {r1.text}")
    loc = r1.headers.get("Location", u1)
    r2 = requests.put(loc, data=payload.encode("utf-8"), timeout=10)
    if r2.status_code not in (200, 201):
        raise RuntimeError(f"CREATE step2 failed: {r2.status_code} {r2.text}")

class LogRebalance(ConsumerRebalanceListener):
    def __init__(self, name="rebalance"):
        self.name = name
    def on_partitions_revoked(self, partitions):
        logging.info(f"[{self.name}] partitions revoked: {partitions}")
    def on_partitions_assigned(self, partitions):
        logging.info(f"[{self.name}] partitions assigned: {partitions}")

def main():
    logging.info(f"-> HDFS writer connected to {BROKER}, topic={TOPIC}, group={GROUP_ID}, offset_reset={AUTO_OFFSET_RESET}")

    webhdfs_mkdirs(OUT_DIR)

    consumer = KafkaConsumer(
        TOPIC,
        bootstrap_servers=BROKER,
        group_id=GROUP_ID,
        enable_auto_commit=True,
        auto_commit_interval_ms=5000,
        auto_offset_reset=AUTO_OFFSET_RESET,
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
        request_timeout_ms=30000,
        session_timeout_ms=15000,
        heartbeat_interval_ms=3000,
        max_poll_records=50,
    )

    consumer.subscribe([TOPIC], listener=LogRebalance("hdfs-writer"))

    while True:
        records = consumer.poll(timeout_ms=2000)
        total = 0
        for tp, msgs in records.items():
            for msg in msgs:
                total += 1
                data = msg.value
                ts = (
                    data.get("event_time")
                    or data.get("event_time_local")
                    or "unknown_ts"
                ).replace(":", "").replace("-", "").replace("T", "_").replace("Z", "")
                fname = f"alerts-{ts}.jsonl"
                path = f"{OUT_DIR}/{fname}"
                try:
                    webhdfs_create_file(path, json.dumps(data))
                    logging.info(f"Wrote {path}")
                except Exception as e:
                    logging.error(f"ERR HDFS create {path}: {e}")
        if total == 0:
            time.sleep(1)

if __name__ == "__main__":
    main()
