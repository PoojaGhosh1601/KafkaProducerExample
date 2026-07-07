package com.pooja.kafka.avro.serializer;

import com.pooja.kafka.avro.Order;
import io.confluent.kafka.serializers.KafkaAvroSerializer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;

import java.util.Properties;

public class OrderProducer {
    private static final Properties properties = new Properties();


    public static void main(String[] args) {
        System.out.println("Order Producer is running...");
        properties.setProperty("bootstrap.servers", "localhost:9092");
        properties.setProperty("key.serializer", KafkaAvroSerializer.class.getName());
        properties.setProperty("value.serializer", KafkaAvroSerializer.class.getName());
        properties.setProperty("schema.registry.url", "http://localhost:8081");

        try (KafkaProducer<String, Order> producer = new KafkaProducer<>(properties)) {
            Order order = new Order("Pooja", "Mac Book Pro", 1);
            ProducerRecord<String, Order> record = new ProducerRecord<>("orderAvroTopic", order.getProduct().toString(), order);
            producer.send(record);

        } catch (Exception e) {
            e.printStackTrace();
        }
    }

}