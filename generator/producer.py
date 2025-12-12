import time
import json
import random
from datetime import datetime

from kafka import KafkaProducer

producer = KafkaProducer(
    bootstrap_servers="kafka:9092",
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    key_serializer=lambda v: str(v).encode("utf-8"),
)

topic = "rides"  # ou o nome que você quiser

print(f"Enviando eventos para o tópico '{topic}'...")

i = 0
while True:
    i += 1
    event = {
        "ride_id": i,
        "user_id": random.randint(1, 1000),
        "city": random.choice(["SP", "RJ", "BH", "SSA", "POA"]),
        "value": round(random.uniform(5, 150), 2),
        "ts": datetime.utcnow().isoformat() + "Z",
    }
    producer.send(topic, key=event["ride_id"], value=event)
    print("Enviado:", event)
    # ajusta a taxa aqui (em segundos)
    time.sleep(1)
