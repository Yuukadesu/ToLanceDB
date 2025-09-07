import lancedb
from StreamConfig import DB_PATH

_db = lancedb.connect(DB_PATH)


def get_db():
    return _db


def topic_to_table_name(topic_name: str):
    if topic_name:
        return topic_name.rsplit('/', 1)[-1]
    return None


def create_or_open_table(topic_name: str):
    table_name = topic_to_table_name(topic_name)
    if table_name not in _db.table_names():
        return _db.create_table(table_name, [{
            "fruit_id": "",
            "state": "",
            "vector": [0.0] * 128,
            "ts": ""
        }])
    return _db.open_table(table_name)