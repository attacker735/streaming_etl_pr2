# Запускайте через source в каждом новом терминале контейнера.
read -r -p 'Bootstrap servers из карточки: ' KAFKA_BOOTSTRAP_SERVERS
read -r -p 'Логин Kafka: ' KAFKA_USERNAME
read -r -s -p 'Пароль Kafka: ' KAFKA_PASSWORD
printf '\n'
read -r -p 'Входной топик: ' KAFKA_INPUT_TOPIC
read -r -p 'Выходной топик: ' KAFKA_OUTPUT_TOPIC
read -r -p 'Префикс consumer groups (со всеми разделителями): ' KAFKA_GROUP_PREFIX
export KAFKA_BOOTSTRAP_SERVERS KAFKA_USERNAME KAFKA_PASSWORD
export KAFKA_INPUT_TOPIC KAFKA_OUTPUT_TOPIC KAFKA_GROUP_PREFIX
export KAFKA_CA_LOCATION=/workspace/certs/cluster-ca.crt