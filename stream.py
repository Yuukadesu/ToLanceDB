import json
import threading
import time
import pulsar

from dbUtils import create_or_open_table
from StreamConfig import (
    FLUSH_INTERVAL_SECONDS,
    FLUSH_MAX_PAYLOAD_BYTES,
    FLUSH_MAX_MSG_COUNT,
)


class Stream:
    """一个 Stream 绑定一个 pulsar topic，同时绑定一个 LanceDB 表。"""

    def __init__(self, topic_name: str, consumer: pulsar.Consumer):
        self.topic_name = topic_name
        self.table = create_or_open_table(topic_name)
        self.consumer = consumer
        self.lock = threading.Lock()
        self.pending_docs = []
        self.pending_msgs = []
        self.pending_bytes = 0
        self.last_flush_ts = time.time()
        self._stop = False
        self._flusher = threading.Thread(
            target=self._timer_loop,
            name="Flusher-" + topic_name,
            daemon=True,
        )
        self._flusher.start()

    def _timer_loop(self):
        while not self._stop:
            time.sleep(1)
            try:
                if self._should_time_flush():
                    self.flush()
            except Exception:
                pass

    def _should_time_flush(self) -> bool:
        with self.lock:
            if not self.pending_msgs:
                return False
            return (time.time() - self.last_flush_ts) >= FLUSH_INTERVAL_SECONDS

    def send(self, msg: pulsar.Message):
        data_bytes = msg.data()
        try:
            doc = json.loads(data_bytes)
        except Exception:
            self.consumer.negative_acknowledge(msg)
            return

        trigger = False
        with self.lock:
            self.pending_docs.append(doc)
            self.pending_msgs.append(msg)
            self.pending_bytes += len(data_bytes)
            if (
                    self.pending_bytes >= FLUSH_MAX_PAYLOAD_BYTES
                    or len(self.pending_msgs) >= FLUSH_MAX_MSG_COUNT
            ):
                trigger = True
        if trigger:
            self.flush()

    def _query_table_for_debug(self, limit=10):
        """查询表数据用于调试"""
        try:
            # 获取表的总行数
            total_count = self.table.count_rows()

            # 查询最新的几条数据
            df = self.table.to_pandas()
            if len(df) > 0:
                latest_data = df.tail(limit)
                print(f"\n=== 调试信息 - Topic: {self.topic_name} ===")
                print(f"表总行数: {total_count}")
                print(f"最新 {limit} 条数据:")
                print(latest_data.to_string(index=False))
                print("=" * 50)
            else:
                print(f"\n=== 调试信息 - Topic: {self.topic_name} ===")
                print("表为空")
                print("=" * 50)
        except Exception as e:
            print(f"查询表数据时出错: {e}")

    def flush(self):
        with self.lock:
            if not self.pending_msgs:
                return
            docs = self.pending_docs
            msgs = self.pending_msgs
            self.pending_docs = []
            self.pending_msgs = []
            self.pending_bytes = 0
            self.last_flush_ts = time.time()

        try:
            # 批量写入 LanceDB
            self.table.add(docs)

            # 写入成功后统一 ack
            for m in msgs:
                self.consumer.acknowledge(m)

            # 调试：显示写入成功信息和查询表数据
            print(f"✅ 成功写入 {len(docs)} 条数据到表: {self.topic_name}")
            self._query_table_for_debug(limit=5)

        except Exception as e:
            print(f"❌ 写入失败: {e}")
            # 写入失败，全部 nack 以便重试
            for m in msgs:
                self.consumer.negative_acknowledge(m)

    def close(self):
        self._stop = True
        try:
            self._flusher.join(timeout=2)
        except Exception:
            pass
