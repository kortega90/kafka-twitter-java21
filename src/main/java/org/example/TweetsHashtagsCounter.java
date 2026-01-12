package org.example;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Printed;

import java.util.ArrayList;
import java.util.List;
import java.util.Properties;

/**
 * Baseado no TweetsHashtagsCounter do material do curso.
 * Lê o tópico "rawtweets" (value = JSON do tweet) e imprime contagem por hashtag.
 */
public class TweetsHashtagsCounter {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    public static void main(String[] args) {
        String bootstrap = env("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092");
        String topic = env("RAW_TWEETS_TOPIC", ProducerTweetsFile.DEFAULT_TOPIC);
        String appId = env("STREAMS_APP_ID", "tweethashtagscounterapp");

        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, appId);
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass().getName());
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.String().getClass().getName());

        StreamsBuilder builder = new StreamsBuilder();
        KStream<String, String> tweets = builder.stream(topic, Consumed.with(Serdes.String(), Serdes.String()));

        tweets.flatMapValues(TweetsHashtagsCounter::extractHashtags)
                .filter((k, hashtag) -> hashtag != null && !hashtag.isBlank())
                .groupBy((k, hashtag) -> hashtag)
                .count()
                .toStream()
                .print(Printed.<String, Long>toSysOut().withLabel("hashtags"));

        Topology topology = builder.build();
        KafkaStreams streams = new KafkaStreams(topology, props);

        Runtime.getRuntime().addShutdownHook(new Thread(streams::close));
        streams.start();
        System.out.println("Streams iniciado. Topic=" + topic + " appId=" + appId + " bootstrap=" + bootstrap);
    }

    /**
     * Extrai hashtags (lista) do JSON.
     * No arquivo do curso, o caminho é entities.hashtags[].tag (Twitter API v2)
     */
    static Iterable<String> extractHashtags(String json) {
        List<String> out = new ArrayList<>();
        try {
            JsonNode root = MAPPER.readTree(json);
            JsonNode hashtags = root.path("entities").path("hashtags");
            if (hashtags.isArray()) {
                for (JsonNode h : hashtags) {
                    String tag = h.path("tag").asText("");
                    if (!tag.isBlank()) out.add(tag);
                }
            }
        } catch (Exception ignored) {
            // se algum value não for JSON, apenas ignora
        }
        return out;
    }

    private static String env(String key, String def) {
        String v = System.getenv(key);
        return (v == null || v.isBlank()) ? def : v;
    }
}
