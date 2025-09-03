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

@Component
@RequiredArgsConstructor
/*
FeedTextWebSocketHandler là WebSocket handler cho server.Nó nhận message từ client (JSON text).
Parse message ra các request cụ thể (subscribe, unsubscribe, ping).
Gọi SessionManager để quản lý session (ai đang subscribe channel nào, gửi pong, xóa session khi disconnect
 */
public class FeedTextWebSocketHandler extends TextWebSocketHandler {
    private final SessionManager sessionManager; //Dùng SessionManager để quản lý các kết nối WebSocket.

    // Hook khi client vừa kết nối thành công qua WebSocket. Ở đây để trống (không xử lý gì).
    @Override
    public void afterConnectionEstablished(WebSocketSession session) throws Exception {
    }

    // 👉 Khi client đóng kết nối → xóa session khỏi SessionManager.
    @Override
    public void afterConnectionClosed(WebSocketSession session, CloseStatus status) throws Exception {
        sessionManager.removeSession(session);
    }

    @Override
    @SneakyThrows
    public void handleTextMessage(WebSocketSession session, TextMessage message) {
        // message.getPayload() lấy chuỗi JSON client gửi.
        // Đây là dòng parse JSON string thành Request object.
        Request request = JSON.parseObject(message.getPayload(), Request.class);

        switch (request.getType()) {
            case "subscribe": {
                // Parse JSON thành SubscribeRequest
                // Gọi sessionManager.subOrUnSub(..., true) để đăng ký kênh.
                SubscribeRequest subscribeRequest = JSON.parseObject(message.getPayload(), SubscribeRequest.class);
                sessionManager.subOrUnSub(session, subscribeRequest.getProductIds(), subscribeRequest.getCurrencyIds(),
                        subscribeRequest.getChannels(), true);
                break;
            }
            case "unsubscribe": {
                UnsubscribeRequest unsubscribeRequest = JSON.parseObject(message.getPayload(), UnsubscribeRequest.class);
                // Gọi sessionManager.subOrUnSub(..., false) để hủy đăng ký kênh.
                sessionManager.subOrUnSub(session, unsubscribeRequest.getProductIds(), unsubscribeRequest.getCurrencyIds(),
                        unsubscribeRequest.getChannels(), false);
                break;
            }
            // Nếu type = "ping": server trả về "pong" → giữ kết nối sống (heartbeat).
            case "ping":
                sessionManager.sendPong(session);
                break;
            default:
        }
    }

}
