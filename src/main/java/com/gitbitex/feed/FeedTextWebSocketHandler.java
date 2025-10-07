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
 * Nhận các tin nhắn văn bản từ client qua WebSocket (JSON).
 *
 * Hỗ trợ 3 loại message chính:
 * subscribe: đăng ký kênh (productIds, currencyIds, channels).
 * unsubscribe: hủy đăng ký kênh.
 * ping: heartbeat → server trả pong.
 * Uỷ quyền cho SessionManager để lưu/huỷ đăng ký và gửi phản hồi.
 * Client (WS) → gửi JSON "type":"subscribe" (kèm danh sách sản phẩm/kênh) → handler parse → gọi sessionManager.subOrUnSub(..., true)
 * → SessionManager cập nhật map subscription và có thể push snapshot ban đầu.
 */
@Component
@RequiredArgsConstructor
public class FeedTextWebSocketHandler extends TextWebSocketHandler {
    private final SessionManager sessionManager;

    @Override
    public void afterConnectionEstablished(WebSocketSession session) throws Exception {
        // Hook khi kết nối WS vừa được thiết lập thành công.
        // Hiện chưa làm gì: có thể dùng để gửi "welcome" hoặc snapshot mặc định.
    }

    @Override
    public void afterConnectionClosed(WebSocketSession session, CloseStatus status) throws Exception {
        // Khi phiên WS đóng → loại phiên khỏi SessionManager để dọn tài nguyê
        sessionManager.removeSession(session);
    }

    @Override
    @SneakyThrows
    public void handleTextMessage(WebSocketSession session, TextMessage message) {
        // 1) Parse payload JSON tối giản để biết "type"
        Request request = JSON.parseObject(message.getPayload(), Request.class);

        // 2) Phân nhánh theo loại message WS
        switch (request.getType()) {
            case "subscribe": {
                // Parse đầy đủ SubscribeRequest: chứa productIds, currencyIds, channels
                SubscribeRequest subscribeRequest = JSON.parseObject(message.getPayload(), SubscribeRequest.class);

                // Đăng ký (true) các kênh mà client yêu cầu
                // - session: phiên của client
                // - productIds: danh sách market muốn nghe (VD: BTC-USDT)
                // - currencyIds: (nếu có) để sub feed về số dư
                // - channels: các kênh (ticker, l2, matches, user, funds, v.v.)
                sessionManager.subOrUnSub(session, subscribeRequest.getProductIds(), subscribeRequest.getCurrencyIds(),
                        subscribeRequest.getChannels(), true);
                break;
            }
            case "unsubscribe": {
                // Tương tự subscribe nhưng isSubscribe = false
                UnsubscribeRequest unsubscribeRequest = JSON.parseObject(message.getPayload(),
                        UnsubscribeRequest.class);
                sessionManager.subOrUnSub(session, unsubscribeRequest.getProductIds(),
                        unsubscribeRequest.getCurrencyIds(),
                        unsubscribeRequest.getChannels(), false); // / isSubscribe = false
                break;
            }
            case "ping":
                // Heartbeat từ client → gửi pong về để giữ kết nối sống
                sessionManager.sendPong(session);
                break;
            default:

        }
    }

}
