package tweetoscope.kafka;

import com.google.gson.*;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

import java.time.Duration;
import java.util.Collections;
import java.util.Properties;

/** Consomme tweets.raw, applique un filtre simple (taille/anglais), réémet dans tweets.filtered */
public class FilterService {
    // IMPORTANT : en Docker, "localhost:9092" ne marche pas ; on lit BOOTSTRAP depuis l'env, sinon fallback local
    private static final String BOOTSTRAP = System.getenv().getOrDefault("BOOTSTRAP", "localhost:9092");
    private static final String IN_TOPIC = "tweets.raw";
    private static final String OUT_TOPIC = "tweets.filtered";
    private static final String GROUP = "filter-service";

    // paramètres de filtre basiques
    private static final int MIN_WORDS = 2;
    private static final String LANG = "en";

    public static void main(String[] args) {
        // consumer conf
        Properties c = new Properties();
        c.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP);
        c.put(ConsumerConfig.GROUP_ID_CONFIG, GROUP);
        c.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        c.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        c.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());

        // producer conf
        Properties p = new Properties();
        p.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP);
        p.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        p.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());

        try (KafkaConsumer<String, String> cons = new KafkaConsumer<>(c);
             KafkaProducer<String, String> prod = new KafkaProducer<>(p)) {
            cons.subscribe(Collections.singletonList(IN_TOPIC));

            Duration timeout = Duration.ofMillis(1000);

            while (true) {
                // 1) on lit UN LOT (peut être vide) — c'est ici que le heartbeat de groupe passe
                ConsumerRecords<String, String> recs = cons.poll(timeout);

                // 2) on traite le lot
                long polled = recs.count();
                long passed = 0L;

                for (ConsumerRecord<String, String> r : recs) {
                    JsonObject t = JsonParser.parseString(r.value()).getAsJsonObject();
                    String lang = t.has("lang") && !t.get("lang").isJsonNull() ? t.get("lang").getAsString() : "";
                    String text = t.has("text") && !t.get("text").isJsonNull() ? t.get("text").getAsString() : "";
                    int words = (int) java.util.Arrays.stream(text.trim().split("\\s+")).filter(s -> !s.isBlank()).count();

                    if (LANG.equalsIgnoreCase(lang) && words >= MIN_WORDS) {
                        String id = t.get("id").getAsString();               // garder la même key
                        prod.send(new ProducerRecord<>(OUT_TOPIC, id, r.value())); // réémet la même valeur JSON
                        passed++;
                    }
                }

                // 3) on imprime un résumé DU LOT, seulement s'il y avait des messages
                if (polled > 0) {
                    System.out.println("[Filter] polled=" + polled + " passed=" + passed);
                }
            }
        }
    }
}
