from kafka import KafkaProducer, KafkaConsumer

class KafkaProducerClient:
    def __init__(self, bootstrap_servers=['localhost:9092']):
        self.producer = KafkaProducer(
            bootstrap_servers=bootstrap_servers,
            value_serializer=lambda v: v.encode('utf-8')
        )
    
    def send(self, topic, value, key=None):
        future = self.producer.send(topic, value=value, key=key)
        return future.get(timeout=10)
    
    def flush(self):
        self.producer.flush()
    
    def close(self):
        self.producer.close()

class KafkaConsumerClient:
    def __init__(self, topics, bootstrap_servers=['localhost:9092'], group_id='my-group'):
        self.consumer = KafkaConsumer(
            *topics,
            bootstrap_servers=bootstrap_servers,
            group_id=group_id,
            value_deserializer=lambda v: v.decode('utf-8'),
            auto_offset_reset='earliest',
            enable_auto_commit=True
        )
    
    def consume(self):
        for message in self.consumer:
            yield message
    
    def close(self):
        self.consumer.close()
