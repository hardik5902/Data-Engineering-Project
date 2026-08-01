#!/bin/bash
export KAFKA_HOME=$HOME/wikistream-kafka/kafka
export JAVA_HOME=$HOME/wikistream-kafka/jdk17
export PATH=$JAVA_HOME/bin:$PATH
echo "--- topics ---"
"$KAFKA_HOME/bin/kafka-topics.sh" --bootstrap-server localhost:9092 --list
echo "--- offsets ---"
"$KAFKA_HOME/bin/kafka-get-offsets.sh" --bootstrap-server localhost:9092 --topic wiki.recentchange.raw
"$KAFKA_HOME/bin/kafka-get-offsets.sh" --bootstrap-server localhost:9092 --topic wiki.revision_tags.raw
"$KAFKA_HOME/bin/kafka-get-offsets.sh" --bootstrap-server localhost:9092 --topic wiki.dlq
