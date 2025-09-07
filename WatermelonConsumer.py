# consumer_lancedb.py
import pulsar

from StreamConfig import PULSAR_URL, SUBSCRIPTION_NAME, TOPICS
from service import Service


client = pulsar.Client(PULSAR_URL)
consumer = client.subscribe(
    TOPICS[2],  # 只订阅apple topic
    subscription_name=SUBSCRIPTION_NAME[2],
)

service = Service(consumer)

try:
    while True:
        msg = consumer.receive()
        try:
            service.process(msg)
        except Exception:
            consumer.negative_acknowledge(msg)
except KeyboardInterrupt:
    pass
finally:
    service.close()
    consumer.close()
    client.close()