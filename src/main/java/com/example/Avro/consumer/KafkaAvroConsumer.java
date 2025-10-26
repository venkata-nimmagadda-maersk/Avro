package com.example.Avro.consumer;

import com.example.Avro.dto.Employee;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

@Service
@Slf4j
public class KafkaAvroConsumer {
    @KafkaListener(topics = "${topic.name}")
    public void consume(ConsumerRecord<String, Employee> consumerRecord) {
        log.info("Consumed Key: " + consumerRecord.key() + " and message: " + consumerRecord.value().toString());
    }
}
