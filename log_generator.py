                                             
import time
import random
import json
import os
from datetime import datetime

# Rastgele veri listeleri
PRODUCTS = ["laptop", "telefon", "kulaklik", "klavye", "mouse"]
ACTIONS = ["view", "click", "add_to_cart", "purchase"]

# Log dosyası yolu: container içinde /data/access.log, lokalde ./access.log
LOG_PATH = os.environ.get("LOG_FILE", "access.log")

def generate_log():
    log = {
        "timestamp": datetime.now().isoformat(),
        "user_id": random.randint(1000, 9999),
        "product": random.choice(PRODUCTS),
        "action": random.choice(ACTIONS),
        "price": round(random.uniform(10.0, 500.0), 2)
    }
    return json.dumps(log)

print(f"Log üretimi basliyor ({LOG_PATH})... (Durdurmak icin CTRL+C)")

# Dosyayı 'append' (ekleme) modunda aç
with open(LOG_PATH, "a") as f:
    while True:
        log_entry = generate_log()
        f.write(log_entry + "\n")
        f.flush() # Tamponu boşaltıp anında dosyaya yaz
        print(f"Yazildi: {log_entry}")
        time.sleep(1) # Saniyede 1 log at