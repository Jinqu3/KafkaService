import time
import random
import logging
from service import KafkaProducerService
from config import TOPIC_NAME, SEND_INTERVAL

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s [PRODUCER] %(levelname)s: %(message)s'
)
logger = logging.getLogger(__name__)


def main():
    # Получаем синглтон Producer
    producer = KafkaProducerService.get_instance(topic=TOPIC_NAME)

    counter = 0

    try:
        logger.info(f"Запуск Producer (топик: {TOPIC_NAME})")

        while True:
            counter += 1

            message = {
                'event_id': counter,
                'user_id': random.randint(1, 1000),
                'action': random.choice(['view', 'click', 'purchase']),
                'item_id': random.randint(1, 10000),
                'timestamp': int(time.time())
            }

            success = producer.send(
                value=message,
                key=str(message['user_id'])  # Ключ для партиционирования
            )

            if success:
                logger.info(f"Отправлено событие #{counter} (user_id={message['user_id']})")

            time.sleep(SEND_INTERVAL)

    except KeyboardInterrupt:
        logger.info("Остановка пользователем")
    finally:
        KafkaProducerService.shutdown()
        logger.info("Приложение завершено")


if __name__ == '__main__':
    main()