
package com.chat.controller;

import com.chat.model.ChatMessage;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/api/chat")
@CrossOrigin(origins = "*")
public class ChatController {

    private final KafkaTemplate<String, Object> kafkaTemplate;

    public ChatController(KafkaTemplate<String, Object> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    @PostMapping("/send")
    public void send(@RequestBody ChatMessage msg) {
        kafkaTemplate.send("chat-messages", msg.getReceiver(), msg);
    }
}
