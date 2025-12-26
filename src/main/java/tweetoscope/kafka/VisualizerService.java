package tweetoscope.kafka;

import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.LongDeserializer;

import java.time.Duration;
import java.util.*;
import java.util.stream.Collectors;

/** Consomme 'counts' (key=hashtag, value=Long) et affiche un top-K console */
public class VisualizerService {
    private static final String BOOTSTRAP = System.getenv().getOrDefault("BOOTSTRAP", "localhost:9092");
    private static final String IN_TOPIC = "counts";
    private static final String GROUP = "visualizer-service";
    private static final int K = 5;

    public static void main(String[] args) {
        Properties c = new Properties();
        c.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP);
        c.put(ConsumerConfig.GROUP_ID_CONFIG, GROUP);
        c.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        c.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        c.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, LongDeserializer.class.getName());

        Map<String, Long> counts = new HashMap<>();
        try (KafkaConsumer<String, Long> cons = new KafkaConsumer<>(c)) {
            cons.subscribe(Collections.singletonList(IN_TOPIC));
            Duration timeout = Duration.ofMillis(1000);
            while (true) {
                ConsumerRecords<String, Long> recs = cons.poll(timeout);
                for (ConsumerRecord<String, Long> r : recs) {
                    if (r.value() != null) counts.put(r.key(), r.value());
                }
                if (!recs.isEmpty()) {
                    var top = counts.entrySet().stream()
                            .sorted(Map.Entry.<String, Long>comparingByValue().reversed())
                            .limit(K)
                            .collect(Collectors.toList());
                    System.out.println("Top-" + K + " => " + top);
                }
            }
        }
    }
}