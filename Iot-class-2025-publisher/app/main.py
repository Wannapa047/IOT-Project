import asyncio
import json
import os
import sys
import logging
import pandas as pd
from aiomqtt import Client
from datetime import datetime

# Fix Windows event loop policy
if sys.platform.lower() == "win32" or os.name.lower() == "nt":
    from asyncio import set_event_loop_policy, WindowsSelectorEventLoopPolicy
    set_event_loop_policy(WindowsSelectorEventLoopPolicy())

# Load env vars
from dotenv import load_dotenv
load_dotenv(os.path.dirname(os.path.abspath(__file__)) + "/.env")

MQTT_BROKER = os.getenv("MQTT_GATEWAY", "localhost")
MQTT_TOPIC = os.getenv("MQTT_TOPIC", "iot-frames-model")
MQTT_PORT = os.getenv("MQTT_PORT", "1883")
MQTT_QOS = os.getenv("MQTT_QOS", "1")
LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO")

log_level_str = LOG_LEVEL.upper()
log_level = getattr(logging, log_level_str, logging.INFO)
logging.basicConfig(
    level=log_level,
    format='[%(asctime)s] [%(levelname)s] %(message)s',
    datefmt='%Y-%m-%d %H:%M:%S'
)

# Read dataset once at start
DATASET_FILE = "usa_rain_prediction_withTimes.csv"
df = pd.read_csv(DATASET_FILE)

# Sensor configs (unchanged)
sensor_ids_str = os.getenv("SENSOR_IDS", "0")
sensor_ids = [int(x.strip()) for x in sensor_ids_str.split(",") if x.strip().isdigit()]
sensor_configs = [
    {
        "id": f"{i:03}{i:03}{i:03}",
        "name": "6510301010",
        "place_id": f"{i:03}{i:03}{i:03}"
    }
    for i in sensor_ids
]

# Coroutine to publish sensor data repeatedly  
async def publish_sensor(sensor_config):
    logging.info(f"[{sensor_config['name']}] Connecting to {MQTT_BROKER}:{MQTT_PORT} ...")
    async with Client(MQTT_BROKER) as client:
        logging.info(f"[{sensor_config['name']}] Connected.")
        # Iterate over dataset rows
        for _, row in df.iterrows():
            sensor_data = {
                "id": sensor_config["id"],
                "name": sensor_config["name"],
                "place_id": sensor_config["place_id"],
                "payload": {
                    "temperature": float(row["Temperature"]),
                    "humidity": float(row["Humidity"]),
                    "wind_speed": float(row["Wind Speed"]),
                    "precipitation": float(row["Precipitation"]),
                    "cloud_cover": float(row["Cloud Cover"]),
                    "pressure": float(row["Pressure"]),
                    "timestamp": int(pd.to_datetime(row["Date"]).timestamp() * 1000),   # use dataset date
                    "location": row["Location"],
                }
            }

            # Only include rain_tomorrow for ground-truth sensor
            if sensor_config["name"] == "6510301010":
                sensor_data["payload"]["rain_tomorrow"] = int(row["Rain Tomorrow"])

            message = json.dumps(sensor_data)
            await client.publish(topic=MQTT_TOPIC, payload=message.encode(), qos=int(MQTT_QOS))

            logging.info(f"PUBLISHED: {sensor_config['name']} -> {message}")

            # simulate delay between rows
            await asyncio.sleep(0.5)

        logging.info(f"[{sensor_config['name']}] Dataset exhausted. Stopping publisher.")

async def main():
    await asyncio.gather(*(publish_sensor(config) for config in sensor_configs))

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        logging.info("Shutdown requested. Exiting...")
