package tweetoscope.kafka;

import com.google.gson.*;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.serialization.StringSerializer;

import java.nio.file.*;
import java.util.Properties;

/** Lit le fichier TestBases/*Base.txt et pousse chaque Tweet dans le topic tweets.raw */
public class ReplayerProducer {
    // IMPORTANT : en Docker, "localhost:9092" ne marche pas ; on lit BOOTSTRAP depuis l'env, sinon fallback local
    private static final String BOOTSTRAP = System.getenv().getOrDefault("BOOTSTRAP", "localhost:9092");
    private static final String TOPIC = "tweets.raw";

    public static void main(String[] args) throws Exception {
        // 1) fichier d'entrée : en local => TestBases/..., en Docker => on passe /data/... via args[0]
        String path = (args.length > 0) ? args[0] : "TestBases/largeTestBase.txt";
        String json = Files.readString(Paths.get(path));

        // 2) config producer
        Properties p = new Properties();
        p.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP);
        p.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        p.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());

        try (KafkaProducer<String, String> producer = new KafkaProducer<>(p)) {
            // 3) même format que MockTwitterStreamRecorded : objet JSON avec un array "tweets"
            JsonArray arr = JsonParser.parseString(json).getAsJsonObject().getAsJsonArray("tweets");
            Gson gson = new Gson();

            int i = 0; // (optionnel) progression
            for (JsonElement e : arr) {
                JsonObject t = e.getAsJsonObject();
                String id = t.get("id").getAsString();     // key = tweetId
                String value = gson.toJson(t);             // value = Tweet JSON (String)
                producer.send(new ProducerRecord<>(TOPIC, id, value));

                if (++i % 50000 == 0) { // (optionnel)
                    System.out.println("Replayer sent " + i + " records...");
                }
            }
            producer.flush();
            System.out.println("Replayer done: " + arr.size() + " tweets sent to " + TOPIC);
        }
    }
}
