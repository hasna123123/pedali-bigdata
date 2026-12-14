# Recrée le topic trips (3 partitions) : les offsets repartent de 0.
# Arrêter d'abord le producteur et les notebooks Spark.
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --delete --topic trips
Start-Sleep -Seconds 5
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --topic trips --partitions 3 --replication-factor 1
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --describe --topic trips
