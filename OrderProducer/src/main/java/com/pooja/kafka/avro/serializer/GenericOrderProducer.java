package com.pooja.kafka.avro.serializer;

import io.confluent.kafka.serializers.KafkaAvroSerializer;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;

import java.util.Properties;

public class GenericOrderProducer {
    private static final Properties properties = new Properties();


    public static void main(String[] args) {
        System.out.println("Order Producer is running...");
        properties.setProperty("bootstrap.servers", "localhost:9092");
        properties.setProperty("key.serializer", KafkaAvroSerializer.class.getName());
        properties.setProperty("value.serializer", KafkaAvroSerializer.class.getName());
        properties.setProperty("schema.registry.url", "http://localhost:8081");

        try (KafkaProducer<String, GenericRecord> producer = new KafkaProducer<>(properties)) {
            Schema.Parser parser = new Schema.Parser();
            Schema schema = parser.parse("{\"type\":\"record\",\"name\":\"Order\",\"namespace\":\"com.pooja.kafka.avro\",\"fields\"" +
                    ":[{\"name\":\"customerName\",\"type\":\"string\"},{\"name\":\"product\",\"type\":\"string\"}," +
                    "{\"name\":\"quantity\",\"type\":\"int\"}]}");
            GenericRecord order = new GenericData.Record(schema);
            order.put("customerName", "Pooja");
            order.put("product", "Mac Book Pro");
            order.put("quantity", 1);
            //Order order = new Order("Pooja", "Mac Book Pro", 1);
            ProducerRecord<String, GenericRecord> record = new ProducerRecord<>("orderAvroGRTopic", order.get("customerName").toString(), order);
            producer.send(record);

        } catch (Exception e) {
            e.printStackTrace();
        }
    }
}