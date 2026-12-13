$k = "/opt/kafka/bin/kafka-topics.sh"
$b = "kafka:19092"
foreach ($t in "vacancies", "answers") {
    docker exec hh-kafka $k --bootstrap-server $b --create --if-not-exists --topic $t --partitions 1 --replication-factor 1
}
docker exec hh-kafka $k --bootstrap-server $b --list
docker exec hh-kafka $k --bootstrap-server $b --describe