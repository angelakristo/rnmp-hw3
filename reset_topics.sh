#!/usr/bin/env bash

KT="docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092"

TOPICS="health_data health_data_predicted health_data_labels health_data_accuracy"

for t in $TOPICS; do
  $KT --delete --if-exists --topic "$t"
done
sleep 2

$KT --create --topic health_data --partitions 1 --replication-factor 1
$KT --create --topic health_data_predicted --partitions 1 --replication-factor 1
$KT --create --topic health_data_labels --partitions 1 --replication-factor 1
$KT --create --topic health_data_accuracy --partitions 1 --replication-factor 1 \
    --config message.timestamp.type=LogAppendTime

$KT --list
