import json
import threading
import logging
from confluent_kafka import Producer
from config import PRODUCER_CONFIG, TOPIC_NAME, SEND_INTERVAL
from typing import Optional

logger = logging.getLogger(__name__)

class KafkaProducerService:
    _instanse:Optional['KafkaProducerService'] = None
    _lock = threading.Lock()

    def __new__(cls, *args, **kwargs):
        if cls._instanse is None:
            with cls._lock:
                cls._instanse = super().__new__(cls)
                cls._instanse._initialized = False
        return cls._instanse


    def __init__(self, topic: str = None, config: dict = None):

        if self._initialized:
            return

        self.topic = topic or PRODUCER_CONFIG.get('topic','events')
        self.config = {**PRODUCER_CONFIG, **(config or {})}
        self.max_retries = 10
        self._producer: Optional[Producer] = None
        self._initialized = True
        self._connect()

    def _connect(self):
        try:
            self._producer = Producer(self.config)
            self._producer.list_topics(timeout=10)
            logger.info("Подключился к Kafka установлено")
        except Exception as e:
            logger.error(f"Ошибка подключения Producer: {e}")
            raise

    def _delivery_callback(self,err, msg):
        """Колбэк для подтверждения доставки"""
        if err:
            logger.error(f'Ошибка доставки: {err}')
        else:
            logger.info(f'Сообщение доставлено: topic={msg.topic()}, partition={msg.partition()}, offset={msg.offset()}')

    def send(self,value:dict ,key:str = None,topic: str = None, max_retries=10)->bool:
        """Отправка сообщения"""
        if not self._producer:
            logger.error('Продюсер не подключён')
            return False

        for attempt in range(max_retries):
            try:
                self._producer.produce(topic=self.topic,
                                 key=str(key).encode('utf-8'),
                                 value=json.dumps(value).encode('utf-8'),
                                 callback=self._delivery_callback
                                 )
                self._producer.poll(0)
            except BufferError:
                logger.warning(f"Буфер полон, попытка {attempt + 1}/{max_retries}")
                self._producer.poll(0.5)
            except Exception as e:
                logger.error(f"Ошибка отправки: {e}")
                return False

    def flush(self):
        """Отправка сообщений из буфера"""
        if self._producer:
            self._producer.flush(10)

    def close(self):
        """Закрытие Producer"""
        if self._producer:
            self.flush()
            self._producer.close()
            logger.info("Producer закрыт")

    @classmethod
    def get_instance(cls,topic:str = None) -> 'KafkaProducerService':
        """Получить экземпляр синглтона"""
        return cls(topic=topic)

    @classmethod
    def shutdown(cls):
        """Закрыть синглтон"""
        if cls._instanse:
            cls._instanse.close()
            cls._instanse = None

