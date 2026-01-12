# kafka-twitter-java21

Projeto simples (Java 21 + Kafka 3.7) para acompanhar as aulas (producer lendo `tweets.txt` + Kafka Streams contando hashtags).

## Pré-requisitos
- Kafka rodando (pode ser 1 broker ou cluster local)
- Java 21
- Maven

## 1) Criar o tópico (no seu Kafka)
Use o nome do curso: `rawtweets`.

Exemplo (cluster com 3 brokers):
```bash
$KAFKA_HOME/bin/kafka-topics.sh --create \
  --topic rawtweets \
  --bootstrap-server localhost:9092 \
  --partitions 2 \
  --replication-factor 3
```

Se você estiver rodando só 1 broker, use `--replication-factor 1`.

## 2) Rodar o Producer (lê o tweets.txt e publica no Kafka)
```bash
mvn -q -DskipTests exec:java -Dexec.mainClass=org.example.ProducerTweetsFile
```

Configurações por env var:
- `KAFKA_BOOTSTRAP_SERVERS` (default: `localhost:9092`)
- `TWEETS_FILE` (default: `tweets.txt`)
- `RAW_TWEETS_TOPIC` (default: `rawtweets`)

## 3) Rodar o Streams (conta hashtags)
```bash
mvn -q -DskipTests exec:java -Dexec.mainClass=org.example.TweetsHashtagsCounter
```

Configurações por env var:
- `KAFKA_BOOTSTRAP_SERVERS` (default: `localhost:9092`)
- `RAW_TWEETS_TOPIC` (default: `rawtweets`)
- `STREAMS_APP_ID` (default: `tweethashtagscounterapp`)

## 4) Consumer simples (debug)
```bash
mvn -q -DskipTests exec:java -Dexec.mainClass=org.example.ConsumerPrinter
```

## Logs (pra não "inundar" o console)
O `src/main/resources/logback.xml` já deixa os logs do Kafka em WARN.
