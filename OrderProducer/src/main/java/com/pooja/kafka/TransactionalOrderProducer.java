package com.pooja.kafka;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;

import java.util.Properties;

public class TransactionalOrderProducer {
    private static final Properties properties = new Properties();


    public static void main(String[] args) {
        System.out.println("Order Producer is running...");
        properties.setProperty(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        properties.setProperty(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.StringSerializer");
        properties.setProperty(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.IntegerSerializer");
        properties.setProperty(ProducerConfig.TRANSACTIONAL_ID_CONFIG,"order-producer-1"); // This configuration sets the transactional ID for the producer. The transactional ID is used to identify the producer and its transactions. It should be unique for each producer instance. Setting this configuration enables transactions for the producer.
        //properties.setProperty(ProducerConfig.MAX_BLOCK_MS_CONFIG,"1000"); // This configuration sets the maximum amount of time to block when sending a message. The default value is 60 seconds. Decreasing this value can improve responsiveness in case of failures, but may also increase the likelihood of false positives.
        try (KafkaProducer<String, Integer> producer = new KafkaProducer<>(properties)) {
            producer.initTransactions();
            ProducerRecord<String, Integer> record1 = new ProducerRecord<>("OrderTopic", "Mac Book Pro", 100);
            ProducerRecord<String, Integer> record2 = new ProducerRecord<>("OrderTopic", "Mac Book Pro", 100);
            producer.beginTransaction();
            producer.send(record1);
            producer.send(record2);
            producer.commitTransaction();
            System.out.println("Order sent successfully");

//            producer.send(record, (metadata1, exception) -> {
//                if (exception != null) {
//                    producer.abortTransaction();
//                    exception.printStackTrace();
//                } else {
//                    System.out.println("Partition: " + metadata1.partition() + ", Offset: " + metadata1.offset());
//                }
//            });
        } catch (Exception e) {
            e.printStackTrace();
        }
    }

}