import os
import requests
from urllib.parse import urlencode, quote_plus

KAFKA_BROKER = os.getenv("KAFKA_BROKER", "kafka:9092")
TOPIC_RAW = os.getenv("TOPIC_RAW", "weather_stream")
TOPIC_TRANSFORMED = os.getenv("TOPIC_TRANSFORMED", "weather_transformed")

HDFS_NAMENODE = os.getenv("HDFS_NAMENODE", "http://namenode:9870")
HDFS_BASE_PATH = os.getenv("HDFS_BASE_PATH", "/hdfs-data")
HDFS_USER = os.getenv("HDFS_USER", "hdfs")

OPEN_METEO_BASE = os.getenv("OPEN_METEO_BASE", "https://api.open-meteo.com/v1/forecast")
OPEN_METEO_GEOCODE = os.getenv("OPEN_METEO_GEOCODE", "https://geocoding-api.open-meteo.com/v1/search")

def geocode_city(city: str, country: str | None = None) -> dict:
    params = {"name": city, "count": 1, "language": "en", "format": "json"}
    if country:
        params["country"] = country

    url = f"{OPEN_METEO_GEOCODE}?{urlencode(params)}"
    r = requests.get(url, timeout=10)
    r.raise_for_status()
    data = r.json()
    results = data.get("results") or []
    if not results:
        raise ValueError(f"City not found: {city} {country or ''}".strip())
    best = results[0]
    return {
        "city": best.get("name", city),
        "country": best.get("country", country or ""),
        "latitude": float(best["latitude"]),
        "longitude": float(best["longitude"]),
    }


def fetch_current_weather(lat: float, lon: float) -> dict:
    params = {
        "latitude": lat,
        "longitude": lon,
        "current": ["temperature_2m", "wind_speed_10m", "weather_code"],
        "timezone": "auto",
    }

    q = []
    for k, v in params.items():
        if isinstance(v, list):
            for each in v:
                q.append((k, each))
        else:
            q.append((k, v))
    query = "&".join([f"{quote_plus(str(k))}={quote_plus(str(v))}" for k, v in q])
    url = f"{OPEN_METEO_BASE}?{query}"

    r = requests.get(url, timeout=10)
    r.raise_for_status()
    return r.json()


def _nn(path: str, op: str, extra: str = "") -> str:
    sep = "&" if "?" in path else "?"
    return f"{HDFS_NAMENODE}/webhdfs/v1{path}{sep}op={op}&user.name={HDFS_USER}{extra}"


def webhdfs_mkdirs(dir_path: str, user: str | None = None):
    url = _nn(dir_path, "MKDIRS")
    r = requests.put(url, timeout=5)
    return (r.ok, None) if r.ok else (False, r.text)


def webhdfs_create_jsonl(file_path: str, data: str, user: str | None = None):
    url1 = _nn(file_path, "CREATE", "&overwrite=false")
    r1 = requests.put(url1, allow_redirects=False, timeout=5)
    if r1.status_code not in (201, 307):
        return False, f"CREATE step1 failed: {r1.status_code} {r1.text}"

    loc = r1.headers.get("Location")
    if not loc:
        loc = url1
    r2 = requests.put(loc, data=data.encode("utf-8"), timeout=10)
    if r2.status_code not in (200, 201):
        return False, f"CREATE step2 failed: {r2.status_code} {r2.text}"
    return True, None
