import os
import logging
import joblib  # For saving/loading the model
import json
from datetime import datetime, timezone
from river import tree, preprocessing, metrics
from quixstreams import Application
from dotenv import load_dotenv
from influxdb_client import InfluxDBClient, Point, WriteOptions

# Load environment variables from .env file
load_dotenv(".env")

# Configure logging
log_level_str = os.getenv("LOG_LEVEL", "INFO").upper()
log_level = getattr(logging, log_level_str, logging.INFO)
logging.basicConfig(
    level=log_level,
    format='[%(asctime)s] [%(levelname)s] %(message)s',
    datefmt='%Y-%m-%d %H:%M:%S'
)

# Load configurations
KAFKA_BROKER = os.getenv("KAFKA_BROKER", "localhost:9092")
KAFKA_INPUT_TOPIC = os.getenv("KAFKA_INPUT_TOPIC", "event-frames-model")
KAFKA_OUTPUT_TOPIC = os.getenv("KAFKA_OUTPUT_TOPIC", "rain-tomorrow-prediction")
MODEL_LOCATION = os.getenv("MODEL_LOCATION", "/app/rain_tomorrow_model.pkl")

INFLUX_URL = os.getenv("INFLUX_URL")
INFLUX_TOKEN = os.getenv("INFLUX_TOKEN")
INFLUX_ORG = os.getenv("INFLUX_ORG")
INFLUX_BUCKET = os.getenv("INFLUX_BUCKET")

# Initialize InfluxDB client
try:
    influx_client = InfluxDBClient(url=INFLUX_URL, token=INFLUX_TOKEN, org=INFLUX_ORG)
    influx_writer = influx_client.write_api(write_options=WriteOptions(batch_size=1, flush_interval=1))
    logging.info("✅ InfluxDB client initialized successfully")
except Exception as e:
    logging.error(f"❌ Failed to initialize InfluxDB client: {e}")
    exit(1)

# Load or initialize the online model
if os.path.exists(MODEL_LOCATION):
    model = joblib.load(MODEL_LOCATION)
    logging.info(f"✅ Loaded model from {MODEL_LOCATION}")
else:
    model = preprocessing.StandardScaler() | tree.HoeffdingTreeClassifier() # HoeffdingTreeClassifier
    logging.info(f"📦 Initialized new model")

# Metrics for evaluation
metric_acc = metrics.Accuracy()
metric_mae = metrics.MAE()
metric_recall = metrics.Recall()

# Record counter for triggering model save
counter = 0

# Setup QuixStreams application
try:
    app = Application(
        broker_address=KAFKA_BROKER,
        loglevel="INFO",
        auto_offset_reset="earliest",
        state_dir=os.path.join(os.path.dirname(os.path.abspath(__file__)), "state"),
        consumer_group="predict-from-kafka-online"
    )
    input_topic = app.topic(KAFKA_INPUT_TOPIC, value_deserializer="json")
    producer = app.get_producer()
    output_topic = app.topic(KAFKA_OUTPUT_TOPIC, value_serializer="json")
    logging.info(f"✅ Kafka topics configured: input='{KAFKA_INPUT_TOPIC}', output='{KAFKA_OUTPUT_TOPIC}'")
except Exception as e:
    logging.error(f"❌ Failed to setup QuixStreams application or topics: {e}")
    exit(1)

# Handler function to process each message from Kafka
def handle_message(data):
    global counter
    try:
        sensor_name = data.get("name", "")
        payload = data.get("payload", {})

        # Features for model
        x = {
            "temperature": payload["temperature"],
            "humidity": payload["humidity"],
            "pressure": payload["pressure"],
            "wind_speed": payload.get("wind_speed", 0.0),
            "precipitation": payload.get("precipitation", 0.0),
            "cloud_cover": payload.get("cloud_cover", 0.0)
        }

        # Make prediction before learning
        prediction = model.predict_one(x)

        # Parse timestamp
        raw_ts = payload.get("timestamp")
        if isinstance(raw_ts, int) or isinstance(raw_ts, float):  # milliseconds
            timestamp = datetime.fromtimestamp(raw_ts / 1000, tz=timezone.utc)
        elif isinstance(raw_ts, str):
            try:
                timestamp = datetime.fromisoformat(raw_ts)
            except ValueError:
                timestamp = datetime.strptime(raw_ts, "%Y-%m-%d")
                timestamp = timestamp.replace(tzinfo=timezone.utc)
        else:
            timestamp = datetime.now(timezone.utc)

        if sensor_name == "6510301010":
            actual_rain = payload.get("rain_tomorrow", None)
            if actual_rain is not None:
                # Update the model with true value
                model.learn_one(x, actual_rain)

                # Update metrics
                metric_acc.update(actual_rain, prediction)
                metric_mae.update(actual_rain, prediction)
                metric_recall.update(actual_rain, prediction)

                logging.info(
                    f"🔍[Model Sensor] {sensor_name} Predict={prediction}, "
                    f"Target={actual_rain}, Acc={metric_acc.get():.3f}, MAE={metric_mae.get():.3f}"
                )

                # Save the model every 10 records
                counter += 1
                if counter % 10 == 0:
                    joblib.dump(model, MODEL_LOCATION)
                    logging.info(f"💾 Model saved after {counter} records to {MODEL_LOCATION}")
                    counter = 0
            else:
                logging.warning("[Model Sensor] rain_tomorrow not found in payload")
                logging.warning(f"📥 First learn only: Target={actual_rain}")


            # logging.info(f"✅!!!! sensor name = '{sensor_name}' also output actual rain value {actual_rain}")
            # Build output payload including actual and predicted values
            result_payload = {
                "location": payload["location"],
                "temperature": payload["temperature"],
                "wind_speed": payload["wind_speed"],
                "humidity": payload["humidity"],
                "precipitation": payload["precipitation"],
                "cloud_cover": payload["cloud_cover"],
                "pressure": payload["pressure"],
                "rain_tomorrow": int(actual_rain) if actual_rain is not None else None,
                "rain_predicted": int(prediction),
                "timestamp": int(timestamp.timestamp() * 1000),
                "date": timestamp.isoformat()
            }
        else:
            # For other sensors (only prediction)
            result_payload = {
                "location": payload["location"],
                "temperature": payload["temperature"],
                "wind_speed": payload["wind_speed"],
                "humidity": payload["humidity"],
                "precipitation": payload["precipitation"],
                "cloud_cover": payload["cloud_cover"],
                "pressure": payload["pressure"],
                "rain_predicted": int(prediction),
                "timestamp": int(timestamp.timestamp() * 1000),
                "date": timestamp.isoformat()
            }

        # Compose final Kafka message
        result = {
            "id": data.get("id", ""),
            "name": sensor_name,
            "place_id": data.get("place_id", ""),
            "payload": result_payload
        }

        new_payload = json.dumps(result).encode("utf-8")

        # Send result to Kafka output topic
        producer.produce(
            topic=output_topic.name,
            key=sensor_name,
            value=new_payload,
            timestamp=int(timestamp.timestamp() * 1000)
        )
        logging.info(f"[📤] Sent prediction to Kafka topic: {KAFKA_OUTPUT_TOPIC}, payload: {json.dumps(result)}")

        # Write only prediction to InfluxDB
        point = (
            Point("rain_prediction")
            .tag("sensor_id", data.get("id", "unknown"))
            .tag("place_id", data.get("place_id", "unknown"))
            .tag("location", payload.get("location", "unknown"))
            .tag("name", sensor_name)
            .field("model_accuracy", metric_acc.get())
            .field("model_mae", metric_mae.get())
            .field("model_recall", metric_recall.get())
            .field("temperature", payload.get("temperature"))
            .field("humidity", payload.get("humidity"))
            .field("wind_speed", payload.get("wind_speed"))
            .field("precipitation", payload.get("precipitation"))
            .field("cloud_cover", payload.get("cloud_cover"))
            .field("pressure", payload.get("pressure"))
            .field("rain_predicted", int(prediction))
            .time(timestamp)
        )

        influx_writer.write(bucket=INFLUX_BUCKET, org=INFLUX_ORG, record=point)
        logging.info("[📊] Wrote prediction to InfluxDB")

    except KeyError as e:
        logging.error(f"❌ Missing key in payload: {e}")
    except Exception as e:
        logging.error(f"❌ Error processing message: {e}")


# Apply the message handler to Kafka dataframe stream
sdf = app.dataframe(input_topic)
sdf = sdf.apply(handle_message)

# Start application
logging.info(f"Connecting to ...{KAFKA_BROKER}")
logging.info(f"🚀 Listening to Kafka topic: {KAFKA_INPUT_TOPIC}")
app.run()
