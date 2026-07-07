package com.pooja.kafka;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;

import java.util.Properties;

public class OrderProducer {
    private static final Properties properties = new Properties();


    public static void main(String[] args) {
        System.out.println("Order Producer is running...");
        properties.setProperty("bootstrap.servers", "localhost:9092");
        properties.setProperty("key.serializer", "org.apache.kafka.common.serialization.StringSerializer");
        properties.setProperty("value.serializer", "org.apache.kafka.common.serialization.IntegerSerializer");

        try (KafkaProducer<String, Integer> producer = new KafkaProducer<>(properties)) {
            ProducerRecord<String, Integer> record = new ProducerRecord<>("OrderTopic", "Mac Book Pro", 100);
            producer.send(record);  // its a fire and forget method, it will not wait for the response from the broker
            //the send method is return a Future object, which can be used to check the status of the send operation
            System.out.println("Order sent successfully");
            //another approach

//            RecordMetadata metadata = producer.send(record).get();
//            System.out.println("Partition: " + metadata.partition() + ", Offset: " + metadata.offset());

            //another approach is to use a callback function to handle the response from the broker
            producer.send(record, (metadata1, exception) -> {
                if (exception != null) {
                    exception.printStackTrace();
                } else {
                    System.out.println("Partition: " + metadata1.partition() + ", Offset: " + metadata1.offset());
                }
            });
        } catch (Exception e) {
            e.printStackTrace();
        }
    }

}