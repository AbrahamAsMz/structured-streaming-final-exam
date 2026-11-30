import json
import random
import time
from datetime import datetime, timezone

from kafka import KafkaProducer


SENSORS = {
    "sensor-01": "greenhouse",
    "sensor-02": "greenhouse",
    "sensor-03": "storage",
    "sensor-04": "storage",
}

READING_RANGES = {
    "greenhouse": ((22.0, 32.0), (55.0, 80.0)),
    "storage": ((16.0, 23.0), (35.0, 55.0)),
}


def generate_reading():
    sensor_id = random.choice(list(SENSORS))
    location = SENSORS[sensor_id]
    temperature_range, humidity_range = READING_RANGES[location]

    return {
        "sensor_id": sensor_id,
        "location": location,
        "temperature_c": round(random.uniform(*temperature_range), 1),
        "humidity_pct": round(random.uniform(*humidity_range), 1),
        "timestamp": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S"),
    }


def main():
    producer = KafkaProducer(bootstrap_servers="kafka:9093")

    try:
        while True:
            reading = generate_reading()
            message = json.dumps(reading)
            producer.send(
                "sensor-readings",
                key=reading["sensor_id"].encode("utf-8"),
                value=message.encode("utf-8"),
            ).get(timeout=10)
            print(f"Sent: {message}", flush=True)
            time.sleep(random.randint(5, 15))
    except KeyboardInterrupt:
        pass
    finally:
        producer.close()


if __name__ == "__main__":
    main()
