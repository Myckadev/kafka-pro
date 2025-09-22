import sys, time, json, os
from datetime import datetime, timezone
from zoneinfo import ZoneInfo
from kafka import KafkaProducer
from utils import geocode_city, fetch_current_weather, KAFKA_BROKER, TOPIC_RAW

USAGE = "Usage: python producer_current_weather.py <city> [country] [interval_sec]"

def iso_z(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")

def main(city: str, country: str | None, interval: int):
    if interval < 1:
        interval = 1

    meta = geocode_city(city, country)
    lat, lon = meta["latitude"], meta["longitude"]

    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BROKER,
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
    )

    print(f"-> Producer for {meta['city']},{meta['country']} every {interval}s on {TOPIC_RAW}", flush=True)

    paris_tz = ZoneInfo("Europe/Paris")

    while True:
        data = fetch_current_weather(lat, lon)
        current = data.get("current", {}) or data.get("current_weather", {})

        now_utc = datetime.now(timezone.utc)
        now_paris = now_utc.astimezone(paris_tz)

        payload = {
            "event_time": iso_z(now_utc),
            "event_time_local": now_paris.isoformat(timespec="seconds"),

            "api_time": current.get("time"),

            "temperature": float(current.get("temperature_2m") or current.get("temperature") or 0.0),
            "windspeed": float(current.get("wind_speed_10m") or current.get("windspeed") or 0.0),
            "weather_code": float(current.get("weather_code") or current.get("weathercode") or 0.0),

            "city": meta["city"],
            "country": meta["country"],
            "latitude": lat,
            "longitude": lon,

            "ts_epoch_ms": int(now_utc.timestamp() * 1000),
        }

        producer.send(TOPIC_RAW, payload)
        producer.flush()
        print("Produced:", payload, flush=True)

        time.sleep(interval)

if __name__ == "__main__":
    if len(sys.argv) < 2:
        print(USAGE)
        sys.exit(1)
    _city = sys.argv[1]
    _country = sys.argv[2] if len(sys.argv) >= 3 else None
    _interval = int(sys.argv[3]) if len(sys.argv) >= 4 else int(os.getenv("INTERVAL", "30"))
    main(_city, _country, _interval)
