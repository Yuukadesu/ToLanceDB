import pulsar
from stream import Stream
from function_stream import FSFunction, FSContext

class Service:
    """管理 topic -> Stream 的映射；路由消息到对应 Stream"""

    def __init__(self, consumer: pulsar.Consumer,function:FSFunction):
        self.function = function
        self.consumer = consumer
        self.topic_to_stream = {}

    def _get_or_create_stream(self, topic_name: str) -> Stream:
        stream = self.topic_to_stream.get(topic_name)
        if stream is None:
            stream = Stream(topic_name, self.consumer)
            self.topic_to_stream[topic_name] = stream
        return stream

    def process(self, msg: pulsar.Message):
        topic_name = msg.topic_name()
        stream = self._get_or_create_stream(topic_name)
        stream.send(msg)

    def close(self):
        for s in list(self.topic_to_stream.values()):
            s.close()