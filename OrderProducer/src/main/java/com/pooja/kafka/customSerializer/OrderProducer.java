package com.pooja.kafka.customSerializer;

import com.pooja.kafka.customSerializer.partitioner.CustomPartitioner;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;

import java.util.Properties;

public class OrderProducer {
    private static final Properties properties = new Properties();


    public static void main(String[] args) {
        System.out.println("Order Producer is running...");
        properties.setProperty(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        properties.setProperty(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.StringSerializer");
        properties.setProperty(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, "com.pooja.kafka.customSerializer.OrderSerializer");
        properties.setProperty("Partitioner.class", CustomPartitioner.class.getName());

        properties.setProperty(ProducerConfig.ACKS_CONFIG,"all"); // This configuration ensures that  how many partition should receives the messages before the producer considers it as successfully sent. The default value is 1, which means that the producer will consider the message as successfully sent as soon as the leader partition receives it. Setting it to "all" ensures that the message is considered successfully sent only when all in-sync replicas have received it.
        properties.setProperty(ProducerConfig.BUFFER_MEMORY_CONFIG, "33554432"); // This configuration sets the total amount of memory available to the producer for buffering. The default value is 32MB. If the buffer is full, the producer will block until space becomes available or until the max.block.ms configuration is reached.
        properties.setProperty(ProducerConfig.COMPRESSION_TYPE_CONFIG, "snappy"); // This configuration sets the compression type for the messages. The default value is none, which means that the messages will not be compressed. Setting it to "snappy" enables Snappy compression, which can reduce the size of the messages and improve throughput. we can also use gzip, lz4, zstd compression types.
        properties.setProperty(ProducerConfig.RETRIES_CONFIG, "2"); // This configuration sets the number of retries the producer will attempt if a send fails. The default value is 0, which means that the producer will not retry. Setting it to a higher value can improve reliability in case of transient failures.
        properties.setProperty(ProducerConfig.RETRY_BACKOFF_MS_CONFIG, "100"); // This configuration sets the amount of time to wait before attempting a retry. The default value is 100ms. Increasing this value can help avoid overwhelming the broker with retries in case of transient failures.
        properties.setProperty(ProducerConfig.BATCH_SIZE_CONFIG, "163844434346");  // This configuration sets the maximum size of a batch of messages that can be sent to a partition. The default value is 16KB. Increasing this value can improve throughput by reducing the number of requests sent to the broker.
        properties.setProperty(ProducerConfig.LINGER_MS_CONFIG, "500"); // This configuration sets the amount of time to wait before sending a batch of messages. The default value is 0ms, which means that the producer will send messages as soon as they are available. Increasing this value can improve throughput by allowing more messages to be batched together.
        properties.setProperty(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, "2000"); // This configuration sets the amount of time to wait for a response from the broker before considering the request as failed. The default value is 30 seconds. Decreasing this value can improve responsiveness in case of failures, but may also increase the likelihood of false positives.
        properties.setProperty(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true"); // This configuration enables idempotence, which ensures that the producer will not send duplicate messages in case of retries. The default value is false, which means that the producer may send duplicate messages in case of retries. Setting it to true enables idempotence, which ensures that the producer will not send duplicate messages even in case of retries.

        try (KafkaProducer<String, Order> producer = new KafkaProducer<>(properties)) {
            Order order = new Order();
            order.setCustomerName("Pooja");
            order.setProduct("Mac Book Pro");
            order.setQuantity(1);
            ProducerRecord<String, Order> record = new ProducerRecord<>("OrderPartitionedTopic", order.getProduct(), order);
            producer.send(record);

        } catch (Exception e) {
            e.printStackTrace();
        }
    }
    //Message Delivery Idempotence: This configuration ensures that the producer will not send duplicate messages in case of retries. The default value is false, which means that the producer may send duplicate messages in case of retries. Setting it to true enables idempotence, which ensures that the producer will not send duplicate messages even in case of retries.
    //There are 3 sementics of message delivery in Kafka:
    //At most once: The message may be lost, but it will never be delivered more than once. This is the default behavior of Kafka.
    //At least once: The message will be delivered at least once, but it may be delivered more than once in case of retries. This is the default behavior of Kafka when retries are enabled.
    //Exactly once: The message will be delivered exactly once, even in case of retries. This is the default behavior of Kafka when idempotence is enabled and the producer is configured to use transactions.
    //by default, Kafka provides at least once delivery semantics. However, by enabling idempotence and using transactions, we can achieve exactly once delivery semantics.

}