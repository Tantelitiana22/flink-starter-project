import json
import time
import uuid
import random
from confluent_kafka import Producer

# -----------------------------------------
# Kafka configuration (Confluent client)
# -----------------------------------------
producer = Producer({
    "bootstrap.servers": "localhost:9092,localhost:9093,localhost:29094",
    "linger.ms": 10,
    "retries": 3
})

EVENT_TYPES = ["USER_ACTION", "ORDER_CREATED", "PAYMENT_PROCESSED", "SENSOR_READING"]


# Delivery report callback
def delivery_report(err, msg):
    if err is not None:
        print(f"❌ Delivery failed: {err}")
    else:
        print(f"✔ Delivered to {msg.topic()} [{msg.partition()}] @ offset {msg.offset()}")


# -----------------------------------------
# Event generator
# -----------------------------------------
def create_event():
    event_type = random.choice(EVENT_TYPES)

    base_event = {
        "eventId": str(uuid.uuid4()),
        "eventType": event_type,
        "timestamp": int(time.time() * 1000),
        "payload": {}
    }

    if event_type == "USER_ACTION":
        base_event["payload"] = {
            "userId": f"user-{random.randint(1, 100)}",
            "action": random.choice(["login", "logout", "click", "purchase"]),
            "device": random.choice(["mobile", "desktop"]),
            "ip": f"10.0.0.{random.randint(1, 254)}"
        }

    elif event_type == "ORDER_CREATED":
        base_event["payload"] = {
            "orderId": f"order-{random.randint(1000, 2000)}",
            "userId": f"user-{random.randint(1, 100)}",
            "amount": round(random.uniform(10.0, 500.0), 2),
            "currency": "USD",
            "items": [
                {"sku": f"SKU-{random.randint(100, 999)}", "qty": random.randint(1, 3)}
                for _ in range(random.randint(1, 3))
            ]
        }

    elif event_type == "PAYMENT_PROCESSED":
        base_event["payload"] = {
            "paymentId": f"pay-{random.randint(500, 1500)}",
            "orderId": f"order-{random.randint(1000, 2000)}",
            "status": random.choice(["SUCCESS", "FAILED"]),
            "method": random.choice(["credit_card", "paypal", "bank"]),
            "amount": round(random.uniform(10.0, 500.0), 2)
        }

    elif event_type == "SENSOR_READING":
        base_event["payload"] = {
            "sensorId": f"sensor-{random.randint(1, 50)}",
            "location": random.choice(["factory-1", "factory-2", "office-1"]),
            "temperature": round(random.uniform(15, 30), 2),
            "humidity": round(random.uniform(30, 80), 2)
        }

    return base_event


# -----------------------------------------
# Main loop – send events forever
# -----------------------------------------
if __name__ == "__main__":
    print("🚀 Producing events to topic 'events'...\n")
    while True:
        event = create_event()
        producer.poll(0)  # Trigger delivery callbacks
        producer.produce(
            topic="events",
            value=json.dumps(event).encode("utf-8"),
            callback=delivery_report,
        )

        print("Sent event:", event)
        time.sleep(1)
