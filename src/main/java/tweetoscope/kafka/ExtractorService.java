package tweetoscope.kafka;

import com.google.gson.*;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

import java.time.Duration;
import java.util.*;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

public class ExtractorService {
    private static final String BOOTSTRAP = System.getenv().getOrDefault("BOOTSTRAP", "localhost:9092");
    private static final String IN_TOPIC = "tweets.filtered";
    private static final String OUT_TOPIC = "hashtags";
    private static final String GROUP = "extractor-service";

    private static final Pattern HASHTAG = Pattern.compile("#(\\p{Alnum}|_)+");

    public static void main(String[] args) {
        Properties c = new Properties();
        c.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP);
        c.put(ConsumerConfig.GROUP_ID_CONFIG, GROUP);
        c.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        c.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        c.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());

        Properties p = new Properties();
        p.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP);
        p.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        p.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());

        try (KafkaConsumer<String, String> cons = new KafkaConsumer<>(c);
             KafkaProducer<String, String> prod = new KafkaProducer<>(p)) {
            cons.subscribe(Collections.singletonList(IN_TOPIC));
            Duration timeout = Duration.ofMillis(1000);

            while (true) {
                ConsumerRecords<String, String> recs = cons.poll(timeout);

                long in = recs.count();
                long out = 0L;

                for (ConsumerRecord<String, String> r : recs) {
                    JsonObject t = JsonParser.parseString(r.value()).getAsJsonObject();
                    String text = t.has("text") && !t.get("text").isJsonNull() ? t.get("text").getAsString() : "";
                    Matcher m = HASHTAG.matcher(text);
                    while (m.find()) {
                        String h = m.group(); // ex: "#Kafka"
                        // clé = hashtag (IMPORTANT pour groupByKey().count() après)
                        prod.send(new ProducerRecord<>(OUT_TOPIC, h, h));
                        out++;
                    }
                }

                if (in > 0) {
                    System.out.println("[Extractor] tweetsIn=" + in + " hashtagsProduced=" + out);
                }
            }
        }
    }
}
