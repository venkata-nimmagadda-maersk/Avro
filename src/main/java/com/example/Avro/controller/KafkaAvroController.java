package com.example.Avro.controller;

import com.example.Avro.dto.Employee;
import com.example.Avro.producer.KafkaAvroProducer;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/kafka")
@Slf4j
public class KafkaAvroController {
    @Autowired
    private KafkaAvroProducer kafkaAvroProducer;

    @GetMapping("/send")
    public ResponseEntity<String> publishMessage(@RequestBody Employee employee) {
        Boolean flag = true;
        try{
            kafkaAvroProducer.send(employee);
            log.info("Message published successfully");
        } catch (Exception e) {
            flag = false;
            log.error("Error publishing message: " + e.getMessage());
        }
        return (Boolean.TRUE.equals(flag))?ResponseEntity.ok("SUCCESS"):ResponseEntity.status(500).body("FAILED");
    }
}
