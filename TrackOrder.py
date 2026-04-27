from kafka import KafkaConsumer
import json

TOPIC = "dbserver1.public.orders"

consumer = KafkaConsumer(
    TOPIC,
    bootstrap_servers="localhost:9092",
    auto_offset_reset="earliest",
    enable_auto_commit=True,
    value_deserializer=lambda x: json.loads(x.decode("utf-8"))
)

def process_message(message):
    payload = message.get("payload")

    if not payload:
        return

    before = payload.get("before")
    after = payload.get("after")

    if not before or not after:
        return

    old_status = before.get("status")
    new_status = after.get("status")

    order_id = after.get("id")

    if old_status == "processed" and new_status == "refunded":
        print(f"Order {order_id}: is refunded")

for msg in consumer:
    try:
        process_message(msg.value)
    except Exception as el:
        print("Error:", el)