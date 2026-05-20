package com.chat.service;

import com.chat.model.ChatMessage;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import org.springframework.web.socket.*;
import org.springframework.web.socket.handler.TextWebSocketHandler;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

@Component   //  VERY IMPORTANT
public class ChatWebSocketHandler extends TextWebSocketHandler {
    private final Map<String, List<ChatMessage>> pendingMessages = new ConcurrentHashMap<>();
    private final Map<String, WebSocketSession> sessions = new ConcurrentHashMap<>();
    private final ObjectMapper mapper = new ObjectMapper();

    @Override
    public void afterConnectionEstablished(WebSocketSession session) throws Exception {
        String user = session.getUri().getQuery().split("=")[1];
        sessions.put(user, session);

        List<ChatMessage> msgs = pendingMessages.remove(user);
        if (msgs != null) {
            for (ChatMessage m : msgs) {
                session.sendMessage(
                        new TextMessage(mapper.writeValueAsString(m))
                );
            }
        }
    }

    @KafkaListener(topics = "chat-messages", groupId = "chat-group")
    public void consume(ChatMessage msg) throws Exception {

        WebSocketSession session = sessions.get(msg.getReceiver());

        if (session != null && session.isOpen()) {
            session.sendMessage(
                    new TextMessage(mapper.writeValueAsString(msg))
            );
        } else {
            pendingMessages
                    .computeIfAbsent(msg.getReceiver(), k -> new ArrayList<>())
                    .add(msg);
        }
    }

}
