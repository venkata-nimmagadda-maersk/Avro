package com.example.Avro.producer;

import com.example.Avro.dto.Employee;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import java.util.UUID;
import java.util.concurrent.CompletableFuture;

@Service
@Slf4j
public class KafkaAvroProducer {
    @Value("${topic.name}")
    private String topicName;

    @Autowired
    private KafkaTemplate<String, Employee> kafkaTemplate;

    public void send(Employee employee) {
        CompletableFuture<SendResult<String, Employee>> send = kafkaTemplate.send(topicName, UUID.randomUUID().toString(),employee);
        send.whenComplete((result, ex) -> {
            if (ex == null) {
                log.info("Message sent successfully to topic: " + result.getRecordMetadata().topic()
                        + " partition: " + result.getRecordMetadata().partition()
                        + " offset: " + result.getRecordMetadata().offset());
            } else {
                log.error("Error sending message: " + ex.getMessage());
            }
        });
    }
}
