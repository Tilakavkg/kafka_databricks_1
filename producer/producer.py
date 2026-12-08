import csv, json, os, random, time, uuid
from datetime import datetime, timedelta, timezone
from confluent_kafka import Producer
from dotenv import load_dotenv

load_dotenv()
TOPIC = os.environ["KAFKA_TOPIC"]

producer = Producer({
    "bootstrap.servers": os.environ["KAFKA_BOOTSTRAP_SERVERS"],
    "security.protocol": "SASL_SSL",
    "sasl.mechanisms": "PLAIN",
    "sasl.username": os.environ["KAFKA_API_KEY"],
    "sasl.password": os.environ["KAFKA_API_SECRET"],
})

customers = [r["customer_id"] for r in csv.DictReader(open("customers.csv"))]
products = {r["product_id"]: float(r["unit_price"]) for r in csv.DictReader(open("products.csv"))}
STATUSES = ["placed", "paid", "shipped", "delivered", "cancelled"]

def on_delivery(err, msg):
    if err:
        print("Delivery failed:", err)

def make_order():
    pid = random.choice(list(products))
    qty = random.randint(1, 5)
    ts = datetime.now(timezone.utc)
    if random.random() < 0.05:                      # late-arriving event
        ts -= timedelta(hours=random.randint(2, 48))
    Orders = {
        "order_id": str(uuid.uuid4()),
        "customer_id": random.choice(customers),
        "product_id": pid,
        "quantity": qty,
        "unit_price": products[pid],
        "amount": round(qty * products[pid], 2),
        "status": random.choices(STATUSES, weights=[40, 30, 15, 10, 5])[0],
        "event_ts": ts.isoformat(),
    }
    if random.random() < 0.02:
        Orders["customer_id"] = "C9999"              # unknown customer
    if random.random() < 0.02:
        Orders["amount"] = None                      # bad record
    return Orders

def send(Orders):
    producer.produce(TOPIC, key=Orders["order_id"], value=json.dumps(Orders),
                     callback=on_delivery)
    producer.poll(0)

if __name__ == "__main__":
    total = int(os.getenv("NUM_ORDERS", 500))
    for i in range(total):
        Orders = make_order()
        send(Orders)
        if random.random() < 0.03:                  # duplicate event
            send(Orders)
        time.sleep(0.05)
    producer.flush()
    print(f"Sent {total} Orders (plus some duplicates)")