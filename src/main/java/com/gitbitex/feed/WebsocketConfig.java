package com.gitbitex.feed;

import lombok.RequiredArgsConstructor;
import org.springframework.context.annotation.Configuration;
import org.springframework.web.socket.config.annotation.EnableWebSocket;
import org.springframework.web.socket.config.annotation.WebSocketConfigurer;
import org.springframework.web.socket.config.annotation.WebSocketHandlerRegistry;

// Đánh dấu đây là class cấu hình Spring
@Configuration
// Bật tính năng WebSocket trong Spring
@EnableWebSocket
@RequiredArgsConstructor
public class WebsocketConfig implements WebSocketConfigurer {
    // Handler chính xử lý text message qua WebSocket (subscribe/unsubscribe/ping/pong...)
    private final FeedTextWebSocketHandler myHandler;
    // Interceptor cho handshake, dùng để xác thực user qua accessToken
    private final AuthHandshakeInterceptor authHandshakeInterceptor;

    @Override
    public void registerWebSocketHandlers(WebSocketHandlerRegistry registry) {
        // Đăng ký endpoint WebSocket tại đường dẫn /ws
        registry.addHandler(myHandler, "/ws")
                // Gắn interceptor để kiểm tra token và set userId vào session trước khi kết nối
                .addInterceptors(authHandshakeInterceptor)
                // Cho phép mọi origin kết nối (nếu triển khai thực tế nên hạn chế domain cụ thể)
                .setAllowedOrigins("*");
    }

}

