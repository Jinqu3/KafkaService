import logging
import os
from service import KafkaConsumerService
from config import TOPIC_NAME

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s [CONSUMER-%(process)d] %(levelname)s: %(message)s'
)
logger = logging.getLogger(__name__)


def handle_message(value: dict, key: str, msg) -> bool:
    """Обработчик входящих сообщений."""
    logger.info(f"Получено: event_id={value.get('event_id')}, user_id={value.get('user_id')}, action={value.get('action')},partition={msg.partition()}, offset={msg.offset()}")

    """
    Бизнес логика
    """

    return True


def main():
    # Получаем синглтон Consumer
    consumer = KafkaConsumerService.get_instance(
        topic=TOPIC_NAME,
        group_id=os.getenv('KAFKA_GROUP_ID', 'my-consumer-group')
    )

    try:
        # Запуск цикла потребления
        consumer.run(
            handler=handle_message
        )
    except Exception as e:
        logger.error(f"Ошибка: {e}")
    finally:
        KafkaConsumerService.shutdown()
        logger.info("Приложение завершено")


if __name__ == '__main__':
    main()