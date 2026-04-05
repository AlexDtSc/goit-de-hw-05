#### Домашнє завдання до теми «Apache Kafka»
'''

Ну що, налаштувалися на виконання домашнього завдання? Тодi полетiли! 🎢
Сьогодні ви зосередитесь на практичному застосуванні Apache Kafka за допомогою Python API, відпрацюванні вміння створювати топіки, записувати дані у топік та читати їх.

Уявіть, що ви працюєте в компанії, яка займається розробкою систем моніторингу для Інтернету Речей (IoT). Основне завдання системи — збирати дані з різних датчиків, що встановлені в декількох різних будівлях, і аналізувати ці дані в реальному часі для відстеження таких показників, як температура та вологість.

Для цього використовується Apache Kafka як платформа обміну повідомленнями, що дозволяє ефективно передавати та обробляти великі обсяги даних.

Ваше завдання — реалізувати декілька компонентів цієї системи, використовуючи Python та Apache Kafka, у відповідності з інструкцією.

Нехай це домашнє завдання розширить вашу перспективу у світі потокових даних! 🧠


Покрокова інструкція виконання

1. Створення топіків в Kafka:
Створіть три топіки в Kafka:
До імен топіків добавте свої імена або інші ідентифікатори, щоб імена топіків не дублювалися.
building_sensors — для зберігання даних з усіх датчиків,
temperature_alerts — для зберігання сповіщень про перевищення допустимого рівня температури,
humidity_alerts — для зберігання сповіщень про вихід рівня вологості за допустимі рамки.

2. Відправка даних до топіків:
Напишіть Python-скрипт, який імітує роботу датчика і періодично відправляє випадково згенеровані дані (температура та вологість) у топік building_sensors.
Дані мають містити ідентифікатор датчика, час отримання даних та відповідні показники.
Один запуск скрипту має відповідати тільки одному датчику. Тобто, для того, щоб імітувати декілька датчиків, необхідно запустити скрипт декілька разів.
ID датчика може просто бути випадковим числом, але постійним (однаковим) для одного запуску скрипту. При повторному запуску ID датчика може змінюватись.
Температура — це випадкова величина від 25 до 45.
Вологість — це випадкова величина від 15 до 85.

3. Обробка даних:
Напишіть Python-скрипт, який підписується на топік building_sensors, зчитує повідомлення і перевіряє отримані дані:
- якщо температура перевищує 40°C, генерує сповіщення і відправляє його в топік temperature_alerts;
- якщо вологість перевищує 80% або сягає менше 20%, генерує сповіщення і відправляє його в топік humidity_alerts.
Сповіщення повинні містити ідентифікатор датчика, значення показників, час та повідомлення про перевищення порогового значення.

4. Остаточні дані:
Напишіть Python-скрипт, який підписується на топіки temperature_alerts та humidity_alerts, зчитує сповіщення виводить на екран повідомлення.
'''

## 1. Створення топіків в Kafka:
'''
Створіть три топіки в Kafka:
До імен топіків добавте свої імена або інші ідентифікатори, щоб імена топіків не дублювалися.
building_sensors — для зберігання даних з усіх датчиків,
temperature_alerts — для зберігання сповіщень про перевищення допустимого рівня температури,
humidity_alerts — для зберігання сповіщень про вихід рівня вологості за допустимі рамки.
'''
from kafka.admin import KafkaAdminClient, NewTopic
from configs import kafka_config

# Створення клієнта Kafka
admin_client = KafkaAdminClient(
    bootstrap_servers=kafka_config['bootstrap_servers'],
    security_protocol=kafka_config['security_protocol'],
    sasl_mechanism=kafka_config['sasl_mechanism'],
    sasl_plain_username=kafka_config['username'],
    sasl_plain_password=kafka_config['password']
)

# Визначення нового топіку
my_name = 'alexdtsc'

topic_name_1 = f'{my_name}_building_sensors'
topic_name_2 = f'{my_name}_temperature_alerts'
topic_name_3 = f'{my_name}_humidity_alerts'

num_partitions = 2
replication_factor = 1

new_topic_1 = NewTopic(name = topic_name_1, num_partitions = num_partitions, replication_factor = replication_factor)
new_topic_2 = NewTopic(name = topic_name_2, num_partitions = num_partitions, replication_factor = replication_factor)
new_topic_3 = NewTopic(name = topic_name_3, num_partitions = num_partitions, replication_factor = replication_factor)

# Створення нового топіку
try:
    admin_client.create_topics(new_topics=[new_topic_1, new_topic_2, new_topic_3], validate_only = False)
    print(f"Topic {[topic_name_1, topic_name_2, topic_name_3]} created successfully.")
except Exception as e:
    print(f"An error occurred: {e}")

# Перевіряємо список існуючих топіків з нашим ім'ям
[print(topic) for topic in admin_client.list_topics() if my_name in topic]

# Закриття зв'язку з клієнтом
admin_client.close()




# # 3. Видалення топіків (на випадок якщо неправильно їх створили)
# topics_to_delete = [topic_name_1, topic_name_2, topic_name_3]

# try:
#     # Передаємо список імен топіків у параметр topics
#     admin_client.delete_topics(topics = topics_to_delete)
#     print(f"Топіки {topics_to_delete} успішно видалено!")
# except Exception as e:
#     print(f"Сталася помилка (можливо, топіки вже видалені): {e}")
# finally:
#     # 4. Закриваємо з'єднання
#     admin_client.close()