package com.gitbitex.feed;

import com.alibaba.fastjson.JSON;
import com.gitbitex.feed.message.Request;
import com.gitbitex.feed.message.SubscribeRequest;
import com.gitbitex.feed.message.UnsubscribeRequest;
import lombok.RequiredArgsConstructor;
import lombok.SneakyThrows;
import org.springframework.stereotype.Component;
import org.springframework.web.socket.CloseStatus;
import org.springframework.web.socket.TextMessage;
import org.springframework.web.socket.WebSocketSession;
import org.springframework.web.socket.handler.TextWebSocketHandler;

/**
 * FeedTextWebSocketHandler
 *
 * Layer: Interface (WebSocket API)
 *
 * Nhiệm vụ:
 * - Xử lý các WebSocket text message từ client.
 * - Parse JSON request (subscribe, unsubscribe, ping).
 * - Quản lý subscription bằng SessionManager:
 *   + subscribe: đăng ký client theo product/channel.
 *   + unsubscribe: hủy đăng ký.
 *   + ping: phản hồi bằng pong (heartbeat).
 * - Khi client đóng kết nối → gỡ bỏ session khỏi SessionManager.
 *
 * Luồng cơ bản:
 * 1. Client mở kết nối WebSocket → afterConnectionEstablished (không xử lý gì).
 * 2. Client gửi JSON request:
 *    - type=subscribe → SessionManager.subOrUnSub(..., true).
 *    - type=unsubscribe → SessionManager.subOrUnSub(..., false).
 *    - type=ping → SessionManager.sendPong(...).
 * 3. Khi kết nối đóng → afterConnectionClosed → removeSession.
 */
@Component
@RequiredArgsConstructor
public class FeedTextWebSocketHandler extends TextWebSocketHandler {
    private final SessionManager sessionManager;

    @Override
    public void afterConnectionEstablished(WebSocketSession session) throws Exception {
    }

    @Override
    public void afterConnectionClosed(WebSocketSession session, CloseStatus status) throws Exception {
        sessionManager.removeSession(session);
    }

    @Override
    @SneakyThrows
    public void handleTextMessage(WebSocketSession session, TextMessage message) {
        Request request = JSON.parseObject(message.getPayload(), Request.class);

        switch (request.getType()) {
            case "subscribe" -> {
                SubscribeRequest subscribeRequest = JSON.parseObject(message.getPayload(), SubscribeRequest.class);
                sessionManager.subOrUnSub(session, subscribeRequest.getProductIds(), subscribeRequest.getCurrencyIds(),
                        subscribeRequest.getChannels(), true);
            }
            case "unsubscribe" -> {
                UnsubscribeRequest unsubscribeRequest = JSON.parseObject(message.getPayload(), UnsubscribeRequest.class);
                sessionManager.subOrUnSub(session, unsubscribeRequest.getProductIds(), unsubscribeRequest.getCurrencyIds(),
                        unsubscribeRequest.getChannels(), false);
            }
            case "ping" -> sessionManager.sendPong(session);
            default -> {
            }
        }
    }
}
