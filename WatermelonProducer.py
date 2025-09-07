import json, random, time, pulsar, datetime

client   = pulsar.Client('pulsar://10.155.210.104:6650')
producer = client.create_producer('persistent://public/default/watermelon')

while True:
    doc = {
        "fruit_id": "Watermelon",
        "state":  random.choice(["A","B"]),
        "vector":  [random.random() for _ in range(128)],
        "ts":      datetime.datetime.utcnow().isoformat()
    }
    producer.send(json.dumps(doc).encode('utf-8'))
    time.sleep(0.5)