# 3. Обробка даних:

'''
Напишіть Python-скрипт, який підписується на топік building_sensors, зчитує повідомлення і перевіряє отримані дані:
- якщо температура перевищує 40°C, генерує сповіщення і відправляє його в топік temperature_alerts;
- якщо вологість перевищує 80% або сягає менше 20%, генерує сповіщення і відправляє його в топік humidity_alerts.

Сповіщення повинні містити ідентифікатор датчика, значення показників, час та повідомлення про перевищення порогового значення.
'''

from kafka import KafkaConsumer
from configs import kafka_config
import json

from kafka import KafkaProducer
import uuid
import time
import random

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
    group_id='my_consumer_group_3'   # Ідентифікатор групи споживачів
)

# Створення Kafka Producer
producer = KafkaProducer(
    bootstrap_servers=kafka_config['bootstrap_servers'],
    security_protocol=kafka_config['security_protocol'],
    sasl_mechanism=kafka_config['sasl_mechanism'],
    sasl_plain_username=kafka_config['username'],
    sasl_plain_password=kafka_config['password'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8'),
    key_serializer=lambda v: json.dumps(v).encode('utf-8')
)

# Назва топіку
my_name = 'alexdtsc'
topic_name_1 = f'{my_name}_building_sensors'
topic_name_2 = f'{my_name}_temperature_alerts'
topic_name_3 = f'{my_name}_humidity_alerts'

# Підпсика на тему
consumer.subscribe([topic_name_1])

print(f"Subscribed to topic '{topic_name_1}' ")

# Обробка повідомлень з топіку
try:
    for message in consumer:
        
        # Дістаємо наш словник з конверта message.value
        sensor_data = message.value

        # Для зручності записуємо дані у змінні
        sensor_id = sensor_data['id_sensor']
        temp = sensor_data['temperature']
        hum = sensor_data['humidity']
        timestamp = sensor_data['timestamp']

        # ПЕРЕВІРКА 1: Температура
        if temp > 40:
            # Формуємо нове повідомлення (алерт)
            alert_temp = {
                'id_sensor': sensor_id,
                'timestamp': timestamp,
                'temperature': temp,
                'humidity': hum,
                'message': 'Attention: 🚨 Temperature exceeds 40°C!'
            }
            # Відправляємо у топік 2
            producer.send(topic_name_2, key=str(uuid.uuid4()), value=alert_temp)
            print(f"🚨 ALERT TEMP: Sensor {sensor_id} (Temp: {temp}°C) sent to {topic_name_2} at {timestamp}")
            
           # ПЕРЕВІРКА 2: Вологість
        if hum > 80 or hum < 20:
            # Формуємо нове повідомлення (алерт)
            alert_hum = {
                'id_sensor': sensor_id,
                'timestamp': timestamp,
                'temperature': temp,
                'humidity': hum,
                'message': 'Attention: 💧 Humidity is beyond threshold (20-80%)!'
            }
            # Відправляємо у топік 3
            producer.send(topic_name_3, key=str(uuid.uuid4()), value=alert_hum)
            print(f"💧 ALERT HUM: Sensor {sensor_id} (Hum: {hum}%) sent to {topic_name_3} at {timestamp}")

except Exception as e:
    print(f"An error occured: {e}")
finally:
    producer.close()
    consumer.close()
