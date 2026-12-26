"""
Generate realistic sample e-commerce data for local testing.
Run: python scripts/generate_sample_data.py
"""

import os
import random
from datetime import datetime, timedelta
import pandas as pd
from faker import Faker
from pathlib import Path

fake = Faker("en_IN")
random.seed(42)
Faker.seed(42)

PROJECT_DIR = Path(__file__).resolve().parents[1]
OUTPUT_DIR = PROJECT_DIR / "data" / "raw"
os.makedirs(OUTPUT_DIR, exist_ok=True)

NUM_CUSTOMERS = 500
NUM_PRODUCTS = 100
NUM_ORDERS = 2000

# ---------- Customers ----------
customers = []
for i in range(1, NUM_CUSTOMERS + 1):
    customers.append({
        "customer_id": f"CUST{i:05d}",
        "first_name": fake.first_name(),
        "last_name": fake.last_name(),
        "email": fake.email(),
        "phone": fake.phone_number(),
        "city": fake.city(),
        "state": fake.state(),
        "country": "India",
        "signup_date": fake.date_between(start_date="-3y", end_date="today").isoformat(),
    })
pd.DataFrame(customers).to_csv(f"{OUTPUT_DIR}/customers.csv", index=False)
print(f"Generated {len(customers)} customers")

# ---------- Products ----------
categories = {
    "Electronics": ["Mobile", "Laptop", "Headphones", "Smartwatch"],
    "Fashion": ["T-Shirt", "Jeans", "Shoes", "Jacket"],
    "Home": ["Furniture", "Kitchen", "Decor", "Bedding"],
    "Books": ["Fiction", "Non-Fiction", "Comics", "Education"],
}
brands = ["Apple", "Samsung", "Nike", "Adidas", "Sony", "Dell", "HP", "Puma", "LocalBrand"]

products = []
for i in range(1, NUM_PRODUCTS + 1):
    cat = random.choice(list(categories.keys()))
    sub = random.choice(categories[cat])
    price = round(random.uniform(199, 49999), 2)
    products.append({
        "product_id": f"PROD{i:04d}",
        "product_name": f"{random.choice(brands)} {sub} {fake.word().title()}",
        "category": cat,
        "subcategory": sub,
        "brand": random.choice(brands),
        "price": price,
        "cost": round(price * random.uniform(0.4, 0.7), 2),
    })
pd.DataFrame(products).to_csv(f"{OUTPUT_DIR}/products.csv", index=False)
print(f"Generated {len(products)} products")

# ---------- Orders & Order Items ----------
statuses = ["PENDING", "CONFIRMED", "SHIPPED", "DELIVERED", "CANCELLED"]
payments = ["UPI", "CREDIT_CARD", "DEBIT_CARD", "COD", "NET_BANKING"]

orders = []
order_items = []
item_id = 1

for i in range(1, NUM_ORDERS + 1):
    order_id = f"ORD{i:06d}"
    cust = random.choice(customers)
    order_date = fake.date_time_between(start_date="-1y", end_date="now")
    status = random.choices(statuses, weights=[5, 15, 20, 50, 10])[0]

    # 1-5 items per order
    num_items = random.randint(1, 5)
    selected_products = random.sample(products, num_items)
    total = 0.0

    for p in selected_products:
        qty = random.randint(1, 3)
        discount = round(random.uniform(0, p["price"] * 0.2), 2) if random.random() > 0.6 else 0
        net = qty * p["price"] - discount
        total += net

        order_items.append({
            "order_item_id": f"ITEM{item_id:07d}",
            "order_id": order_id,
            "product_id": p["product_id"],
            "quantity": qty,
            "unit_price": p["price"],
            "discount": discount,
        })
        item_id += 1

    orders.append({
        "order_id": order_id,
        "customer_id": cust["customer_id"],
        "order_date": order_date.isoformat(sep=" "),
        "status": status,
        "payment_method": random.choice(payments),
        "shipping_address": fake.address().replace("\n", ", "),
        "total_amount": round(total, 2),
    })

pd.DataFrame(orders).to_csv(f"{OUTPUT_DIR}/orders.csv", index=False)
pd.DataFrame(order_items).to_csv(f"{OUTPUT_DIR}/order_items.csv", index=False)
print(f"Generated {len(orders)} orders and {len(order_items)} order items")
print(f"\nSample data written to {OUTPUT_DIR}/")
