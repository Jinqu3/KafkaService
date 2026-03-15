import json
import logging
import threading
from typing import Optional, Callable
from confluent_kafka import Consumer, KafkaException, Message

from config import CONSUMER_CONFIG, TOPIC_NAME

logger = logging.getLogger(__name__)


class KafkaConsumerService:

    _instance: Optional['KafkaConsumerService'] = None
    _lock = threading.Lock()

    def __new__(cls, *args, **kwargs):
        if cls._instance is None:
            with cls._lock:
                if cls._instance is None:
                    cls._instance = super().__new__(cls)
                    cls._instance._initialized = False
        return cls._instance

    def __init__(self, topic: str = None, group_id: str = None, config: dict = None):
        if self._initialized:
            return

        self.topic = topic or CONSUMER_CONFIG.get('topic','events')
        self.group_id = group_id or CONSUMER_CONFIG.get('group.id', 'my-consumer-group')
        self.config = {
            **CONSUMER_CONFIG,
            **(config or {}),
            'group.id': self.group_id,
        }
        self._consumer: Optional[Consumer] = None
        self._running = False
        self._initialized = True

        self._connect()

    def _connect(self):
        """Подключение к Kafka"""
        try:
            self._consumer = Consumer(self.config)
            self._consumer.subscribe(
                [self.topic],
                on_assign=self._on_assign,
                on_revoke=self._on_revoke
            )
            logger.info(f"Consumer подключён: группа='{self.group_id}', топик='{self.topic}'")
        except Exception as e:
            logger.error(f"Ошибка подключения Consumer: {e}")
            raise

    def _on_assign(self, consumer, partitions):
        """Назначены партиции"""
        logger.info(f"Назначены партиции: {[p.partition for p in partitions]}")

    def _on_revoke(self, consumer, partitions):
        """Отзыв партиций (ребалансировка)"""
        logger.info(f"Отзыв партиций: {[p.partition for p in partitions]}")
        # Коммит офсетов перед ребалансировкой
        if partitions:
            consumer.commit(asynchronous=False)

    def _process_message(self, msg: Message, handler: Callable) -> bool:
        """Обработка одного сообщения."""
        try:
            value = json.loads(msg.value())
            key = msg.key()

            success = handler(value, key, msg)

            if success and not self.config.get('enable.auto.commit', False):
                self._consumer.commit(msg, asynchronous=False)
                logger.debug(f"Офсет закоммичен: partition={msg.partition()}, offset={msg.offset()}")

            return success

        except Exception as e:
            logger.error(f"Ошибка обработки сообщения: {e}")
            return False

    def run(self, handler: Callable, poll_timeout: float = 1):
        """Основной цикл потребления сообщений."""

        if not self._consumer:
            logger.error("Consumer не подключён")
            return

        self._running = True
        timeout = poll_timeout

        logger.info(f"Запуск Consumer (группа='{self.group_id}')...")

        try:
            while self._running:
                msg = self._consumer.poll(timeout)

                if msg is None:
                    # Таймаут — нет новых сообщений
                    continue

                if msg.error():
                    logger.error(f"Kafka error: {msg.error()}")
                    continue

                self._process_message(msg, handler)

        except KeyboardInterrupt:
            logger.info("Остановка пользователем")
        except Exception as e:
            logger.error(f"Ошибка обработки: {e}")
        finally:
            self.stop()

    def stop(self):
        """Корректная остановка"""
        self._running = False
        if self._consumer:
            self._consumer.commit(asynchronous=False)
            self._consumer.close()
            logger.info("Consumer закрыт")

    @classmethod
    def get_instance(cls, topic: str = None, group_id: str = None) -> 'KafkaConsumerService':
        """Получить экземпляр синглтона"""
        return cls(topic=topic, group_id=group_id)

    @classmethod
    def shutdown(cls):
        """Закрыть синглтон"""
        if cls._instance:
            cls._instance.stop()
            cls._instance = None