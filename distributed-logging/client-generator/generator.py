import time
import random
import requests

GATEWAY_URL = "http://api-gateway:8000/order"
USERS = ["alice", "bob", "charlie", "diana", "evan"]

def generate_traffic():
    print("Starting automated client traffic generator...")
    time.sleep(10)  # Wait for services to boot
    while True:
        user = random.choice(USERS)
        amount = round(random.uniform(10.0, 500.0), 2)
        try:
            resp = requests.post(GATEWAY_URL, json={"user": user, "amount": amount}, timeout=5)
            data = resp.json()
            print(f"[Client] Sent Order | Correlation-ID: {data.get('correlation_id')}")
        except Exception as e:
            print(f"[Client] Request failed: {e}")
        time.sleep(random.uniform(0.5, 2.0))

if __name__ == "__main__":
    generate_traffic()