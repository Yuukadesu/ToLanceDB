# 配置常量
TOPICS = [
    "persistent://public/default/apple",
    "persistent://public/default/banana",
    "persistent://public/default/watermelon",
]
SUBSCRIPTION_NAME = [
    "sub-apple",
    "sub-banana",
    "sub-watermelon",
]
PULSAR_URL = "pulsar://10.155.210.104:6650"
DB_PATH = "data/sample-lancedb"

# Flush 策略：满足任一条件即触发
FLUSH_INTERVAL_SECONDS = 30
FLUSH_MAX_PAYLOAD_BYTES = 100 * 1024 * 1024  # 100MB
FLUSH_MAX_MSG_COUNT = 5000  # 额外安全阈值，避免长时间未达 100MB