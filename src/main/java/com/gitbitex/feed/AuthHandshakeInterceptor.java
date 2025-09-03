package com.gitbitex.feed;

import com.gitbitex.marketdata.entity.User;
import com.gitbitex.marketdata.manager.UserManager;
import lombok.RequiredArgsConstructor;
import org.jetbrains.annotations.NotNull;
import org.springframework.http.server.ServerHttpRequest;
import org.springframework.http.server.ServerHttpResponse;
import org.springframework.http.server.ServletServerHttpRequest;
import org.springframework.stereotype.Component;
import org.springframework.web.socket.WebSocketHandler;
import org.springframework.web.socket.server.support.HttpSessionHandshakeInterceptor;

import javax.servlet.http.Cookie;
import javax.servlet.http.HttpServletRequest;
import java.util.Map;

/*
Đây là WebSocket handshake interceptor. Nó chạy trước khi WebSocket chính thức mở kết nối.
Mục đích: xác thực user dựa trên accessToken (query param hoặc cookie) và gán thông tin user vào session
attributes → để các handler WS khác (như FeedTextWebSocketHandler) dùng.
Kế thừa HttpSessionHandshakeInterceptor: Spring WebSocket cung cấp, cho phép can thiệp vào quá trình handshake
 */
@Component
@RequiredArgsConstructor
public class AuthHandshakeInterceptor extends HttpSessionHandshakeInterceptor {
    private final UserManager userManager;

    @Override
    public boolean beforeHandshake(@NotNull ServerHttpRequest request, @NotNull ServerHttpResponse response,
                                   @NotNull WebSocketHandler wsHandler,
                                   @NotNull Map<String, Object> attributes) throws Exception {
        // Convert ServerHttpRequest thành HttpServletRequest (để lấy param và cookie).
        // Lấy accessToken từ request.
        HttpServletRequest httpServletRequest = ((ServletServerHttpRequest) request).getServletRequest();
        String accessToken = getAccessToken(httpServletRequest);
        // Nếu có accessToken → nhờ UserManager tìm user.
        // Nếu user hợp lệ → gán CURRENT_USER_ID vào attributes.
        // Sau này khi WS handler chạy (afterConnectionEstablished) → lấy CURRENT_USER_ID từ session attributes để biết client này là user nào.
        if (accessToken != null) {
            User user = userManager.getUserByAccessToken(accessToken);
            if (user != null) {
                attributes.put("CURRENT_USER_ID", user.getId());
            }
        }
        // Luôn trả về true để tiếp tục handshake (ngay cả khi không có user).
        // Có nghĩa: WebSocket không bắt buộc phải đăng nhập, nhưng nếu có token thì sẽ nhận diện user.
        return true;
    }

    // Cách lấy accessToken:
    // Query param: /ws/feed?accessToken=xxx.
    // Nếu không có → tìm trong cookie accessToken
    private String getAccessToken(HttpServletRequest request) {
        String tokenKey = "accessToken";
        String token = request.getParameter(tokenKey);
        if (token == null && request.getCookies() != null) {
            for (Cookie cookie : request.getCookies()) {
                if (cookie.getName().equals(tokenKey)) {
                    token = cookie.getValue();
                }
            }
        }
        return token;
    }
}
