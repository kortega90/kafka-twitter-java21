package org.example;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;

import java.io.BufferedReader;
import java.io.FileReader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Properties;

/**
 * Baseado no ProductorTweetsFichero do material do curso (lê tweets.txt e publica em Kafka). 
 * - Topic default: rawtweets
 * - Key: lang (ex: "es", "en", "pt")
 * - Value: JSON do tweet (linha inteira)
 */
public class ProducerTweetsFile {

    public static final String DEFAULT_TOPIC = "rawtweets";
    private static final ObjectMapper MAPPER = new ObjectMapper();

    public static void main(String[] args) throws Exception {
        String bootstrap = env("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092");
        String topic = env("RAW_TWEETS_TOPIC", DEFAULT_TOPIC);
        String tweetsFile = env("TWEETS_FILE", "tweets.txt");

        if (!Files.exists(Path.of(tweetsFile))) {
            System.err.println("Arquivo não encontrado: " + tweetsFile);
            System.err.println("Dica: rode a partir da raiz do projeto, ou defina TWEETS_FILE=/caminho/para/tweets.txt");
            System.exit(1);
        }

        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        props.put(ProducerConfig.ACKS_CONFIG, "1");
        props.put(ProducerConfig.RETRIES_CONFIG, 3);
        props.put(ProducerConfig.BATCH_SIZE_CONFIG, 16384);
        props.put(ProducerConfig.BUFFER_MEMORY_CONFIG, 33554432);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.StringSerializer");
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.StringSerializer");

        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props);
             BufferedReader br = new BufferedReader(new FileReader(tweetsFile))) {

            long sent = 0;
            String line;
            while ((line = br.readLine()) != null) {
                if (line.isBlank()) continue;

                try {
                    JsonNode root = MAPPER.readTree(line);

                    // No material, o filtro é pelo nó entities.hashtags (se existir, envia)
                    JsonNode hashtagsNode = root.path("entities").path("hashtags");
                    if (hashtagsNode.isMissingNode() || hashtagsNode.isNull() || hashtagsNode.toString().equals("[]")) {
                        continue;
                    }

                    String lang = root.path("lang").asText("");
                    String value = root.toString(); // JSON inteiro
                    producer.send(new ProducerRecord<>(topic, lang, value));
                    sent++;

                    if (sent % 500 == 0) {
                        System.out.println("Enviados: " + sent);
                    }
                } catch (Exception e) {
                    // Se uma linha estiver mal formada, pula e segue
                    System.err.println("Linha inválida (pulando): " + e.getMessage());
                }
            }

            producer.flush();
            System.out.println("Fim. Total enviado: " + sent);
        }
    }

    private static String env(String key, String def) {
        String v = System.getenv(key);
        return (v == null || v.isBlank()) ? def : v;
    }
}
