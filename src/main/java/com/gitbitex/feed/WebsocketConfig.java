package com.gitbitex.feed;

import lombok.RequiredArgsConstructor;
import org.springframework.context.annotation.Configuration;
import org.springframework.web.socket.config.annotation.EnableWebSocket;
import org.springframework.web.socket.config.annotation.WebSocketConfigurer;
import org.springframework.web.socket.config.annotation.WebSocketHandlerRegistry;

// WebsocketConfig
// ------------------------------
// Đây là class cấu hình WebSocket cho ứng dụng Spring.
// - Đăng ký endpoint WebSocket tại "/ws".
// - Gắn FeedTextWebSocketHandler làm handler chính xử lý các message (subscribe/unsubscribe/ping).
// - Thêm AuthHandshakeInterceptor để xác thực accessToken khi handshake và gán userId vào session.
// - Hiện cho phép mọi origin kết nối (*) – trong production nên giới hạn domain cụ thể.
@Configuration
@EnableWebSocket
@RequiredArgsConstructor
public class WebsocketConfig implements WebSocketConfigurer {
    private final FeedTextWebSocketHandler myHandler;
    private final AuthHandshakeInterceptor authHandshakeInterceptor;

    @Override
    public void registerWebSocketHandlers(WebSocketHandlerRegistry registry) {
        registry.addHandler(myHandler, "/ws")
                .addInterceptors(authHandshakeInterceptor)
                .setAllowedOrigins("*");
    }
}

