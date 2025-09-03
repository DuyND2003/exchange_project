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

/**
 * AuthHandshakeInterceptor
 *
 * Layer: WebSocket Security / Interceptor
 *
 * Nhiệm vụ chính:
 * - Can thiệp vào WebSocket handshake để xác thực người dùng.
 * - Tìm `accessToken` từ query param hoặc cookie.
 * - Nếu token hợp lệ → lấy thông tin `User` từ UserManager và gán vào session attributes.
 * - Cho phép các WebSocket handler khác (vd: FeedTextWebSocketHandler) biết client hiện tại là user nào.
 *
 * Hành vi:
 * - beforeHandshake(): thực hiện logic lấy token, xác thực và ghi `CURRENT_USER_ID` vào attributes.
 * - getAccessToken(): hỗ trợ lấy token từ query param trước, nếu không có thì fallback sang cookie.
 *
 * Đặc điểm:
 * - Luôn trả về true trong beforeHandshake → nghĩa là WS kết nối không bắt buộc đăng nhập,
 *   nhưng nếu có token thì sẽ nhận diện được user.
 */
@Component
@RequiredArgsConstructor
public class AuthHandshakeInterceptor extends HttpSessionHandshakeInterceptor {
    private final UserManager userManager;

    @Override
    public boolean beforeHandshake(@NotNull ServerHttpRequest request, @NotNull ServerHttpResponse response,
                                   @NotNull WebSocketHandler wsHandler,
                                   @NotNull Map<String, Object> attributes) throws Exception {
        HttpServletRequest httpServletRequest = ((ServletServerHttpRequest) request).getServletRequest();
        String accessToken = getAccessToken(httpServletRequest);

        if (accessToken != null) {
            User user = userManager.getUserByAccessToken(accessToken);
            if (user != null) {
                attributes.put("CURRENT_USER_ID", user.getId());
            }
        }
        return true;
    }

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

