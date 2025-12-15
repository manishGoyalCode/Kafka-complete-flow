package org.example;

import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.serialization.StringSerializer;

import java.time.Instant;
import java.util.Properties;

public class SimpleKafkaProducer {

    public static void main(String[] args) throws Exception {

        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());

        // production-grade basics
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.RETRIES_CONFIG, 3);
        props.put(ProducerConfig.LINGER_MS_CONFIG, 5);

        KafkaProducer<String, String> producer = new KafkaProducer<>(props);

        String topic = "test-topic";
        int counter = 0;

        System.out.println("Producer started...");

        while (true) {
            String key = "key-" + (counter % 3); // few keys → partition behavior visible
            String value = "msg-" + counter + " @ " + Instant.now();

            ProducerRecord<String, String> record =
                    new ProducerRecord<>(topic, key, value);

            producer.send(record, (metadata, exception) -> {
                if (exception != null) {
                    exception.printStackTrace();
                } else {
                    System.out.printf(
                            "Produced: topic=%s partition=%d offset=%d key=%s%n",
                            metadata.topic(),
                            metadata.partition(),
                            metadata.offset(),
                            key
                    );
                }
            });

            counter++;
            Thread.sleep(1000); // 🔥 1 message per second
        }
    }
}
