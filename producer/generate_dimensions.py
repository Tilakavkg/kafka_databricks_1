import csv, random
from faker import Faker

fake = Faker("en_IN")
Faker.seed(42)
random.seed(42)

SEGMENTS = ["consumer", "small_business", "enterprise"]
CATALOG = {
    "electronics": ["headphones", "power bank", "smartwatch", "speaker"],
    "home": ["mixer grinder", "air fryer", "desk lamp", "water bottle"],
    "fashion": ["backpack", "sneakers", "jacket", "sunglasses"],
    "books": ["novel", "cookbook", "textbook", "planner"],
}

with open("customers.csv", "w", newline="") as f:
    w = csv.writer(f)
    w.writerow(["customer_id", "name", "email", "city", "state", "segment", "signup_date"])
    for i in range(1, 201):
        w.writerow([f"C{i:04d}", fake.name(), fake.email(), fake.city(),
                    fake.state(), random.choice(SEGMENTS),
                    fake.date_between("-3y", "today").isoformat()])

with open("products.csv", "w", newline="") as f:
    w = csv.writer(f)
    w.writerow(["product_id", "product_name", "category", "brand", "unit_price"])
    n = 1
    for category, items in CATALOG.items():
        for item in items:
            for _ in range(3):
                w.writerow([f"P{n:03d}", f"{fake.word().title()} {item}", category,
                            fake.company().split()[0], round(random.uniform(199, 9999), 2)])
                n += 1
print("Wrote customers.csv and products.csv")