from kafka import KafkaConsumer
from configs import kafka_config
import json

# Створення Kafka Consumer
consumer = KafkaConsumer(
    bootstrap_servers=kafka_config['bootstrap_servers'],
    security_protocol=kafka_config['security_protocol'],
    sasl_mechanism=kafka_config['sasl_mechanism'],
    sasl_plain_username=kafka_config['username'],
    sasl_plain_password=kafka_config['password'],
    value_deserializer=lambda v: json.loads(v.decode('utf-8')),
    key_deserializer=lambda v: json.loads(v.decode('utf-8')),
    auto_offset_reset='earliest',  # Зчитування повідомлень з початку
    enable_auto_commit=True,       # Автоматичне підтвердження зчитаних повідомлень
    group_id='alerts_display_group'   # Ідентифікатор групи споживачів
)

# Назва топіку
my_name = 'alexdtsc'
topic_name_1 = f'{my_name}_building_sensors'
topic_name_2 = f'{my_name}_temperature_alerts'
topic_name_3 = f'{my_name}_humidity_alerts'

# Підпсика на тему
consumer.subscribe([topic_name_2, topic_name_3])
print(f"Subscribed to topics: \n -'{topic_name_2}' \n -'{topic_name_3}' ")

# Обробка повідомлень з топіку
try:
    for message in consumer:

        # Визначаємо з якого топіку прийшло повідомлення
        source_topic = message.topic

        # Дістаємо наш словник з конверта message.value
        sensor_data = message.value

        # Для зручності записуємо дані у змінні
        sensor_id = sensor_data['id_sensor']
        temp = sensor_data['temperature']
        hum = sensor_data['humidity']
        timestamp = sensor_data['timestamp']
        message_internal = sensor_data['message']

        # Красиве виведення з вказівкою джерела
        print(f"Source_topic: {source_topic} | Sensor {sensor_id} | Temp: {temp}°C | Hum: {hum}% | Msg: {message_internal}")
        # print(f"From topic {source_topic} received message: {message_internal} of sensor {sensor_id} at {timestamp} with Temp {temp} Hum {hum}")
except Exception as e:
    print(f"An error occurred: {e}")
finally:
    consumer.close()  # Закриття consumer





# Фінальна інструкція як запустити весь PipeLine

'''
1. **Відкрий ТРИ термінали одночасно** (можна розмістити їх поруч на екрані).
2. **Термінал 1:** Запусти `hw-05_4_consumer_aggregating.py` (цей останній скрипт). Він напише `Subscribed...` і почне чекати.
3. **Термінал 2:** Запусти `hw-05_3_consumer_processing.py` (Обробник). Він теж почне чекати на сирі дані.
4. **Термінал 3:** Запусти `hw-05_2_producer.py` (Датчик). 

**Що ти побачиш:**
* У Терміналі 3 побіжать логи генерації сирих даних.
* У Терміналі 2 ти побачиш, як ці дані миттєво фільтруються і генеруються сповіщення.
* У Терміналі 1 ти побачиш, як ці готові сповіщення прилітають на фінальний екран.

Роби скриншот цього "оркестру" — це найкращий доказ того, що ти успішно побудував справжній Data Pipeline на базі Apache Kafka! 
'''
