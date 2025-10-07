package com.gitbitex.feed;

import lombok.RequiredArgsConstructor;
import org.springframework.context.annotation.Configuration;
import org.springframework.web.socket.config.annotation.EnableWebSocket;
import org.springframework.web.socket.config.annotation.WebSocketConfigurer;
import org.springframework.web.socket.config.annotation.WebSocketHandlerRegistry;

/**
 * file WebsocketConfig này là điểm khởi tạo WebSocket server của sàn giao dịch, giúp frontend
 * (trang web trading) có thể nhận dữ liệu realtime từ backend (feed giá, lệnh, khớp lệnh, tài khoản, ...).
 * Bật hỗ trợ WebSocket trong Spring (@EnableWebSocket).
 * Đăng ký endpoint WebSocket tại đường dẫn /ws.
 * Gắn interceptor xác thực (AuthHandshakeInterceptor) để lấy currentUserId từ token/cookie.
 * Gắn WebSocket handler (FeedTextWebSocketHandler) để xử lý tin nhắn đến/đi.
 * Khi người dùng (frontend) mở kết nối WebSocket đến /ws, họ sẽ nhận realtime data như:
 * Thay đổi giá (ticker)
 * Thay đổi order book (l2update)
 * Lệnh khớp (match)
 * Cập nhật số dư tài khoản (funds)
 */
@Configuration
@EnableWebSocket
@RequiredArgsConstructor
public class WebsocketConfig implements WebSocketConfigurer {
    // Handler chính để xử lý các tin nhắn văn bản (JSON) qua WebSocket
    private final FeedTextWebSocketHandler myHandler;
    // Interceptor dùng để xác thực user qua accessToken trong cookie hoặc query param
    private final AuthHandshakeInterceptor authHandshakeInterceptor;

    @Override
    public void registerWebSocketHandlers(WebSocketHandlerRegistry registry) {
        registry.addHandler(myHandler, "/ws") // ✅ Đăng ký endpoint WebSocket ở URL: ws://domain/ws
                .addInterceptors(authHandshakeInterceptor) // ✅ Gắn interceptor để lấy thông tin người dùng trước khi kết nối được chấp nhận
                .setAllowedOrigins("*"); //Cho phép tất cả origin (frontend) kết nối WebSocket (tránh lỗi CORS)
    }

}
