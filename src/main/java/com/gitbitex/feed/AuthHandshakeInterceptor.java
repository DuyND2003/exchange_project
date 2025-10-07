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

@Component
@RequiredArgsConstructor
/**
 * Xác thực người dùng ngay trong bước WebSocket handshake
 * (lấy accessToken từ query/cookie, tra User, gắn vào thuộc tính phiên WS).
 * Khi client mở kết nối WebSocket (bắt tay HTTP → WS), interceptor này sẽ tìm accessToken (từ query hoặc cookie).
 * Nếu token hợp lệ → truy ra User → nhúng CURRENT_USER_ID vào map attributes của phiên WebSocket.
 * Các handler/manager phía sau (vd SessionManager) có thể đọc attributes này để xử lý subscribe kênh cá nhân, phân quyền, v.v.
 * WebSocket không gửi header/cookie mỗi lần message như HTTP request thông thường.
 * Ta cần xác định user ngay khi handshake để cả phiên WS biết “ai đang kết nối” → phục vụ kênh riêng tư (số dư, lệnh cá nhân) hoặc hạn chế subscribe.
 */
public class AuthHandshakeInterceptor extends HttpSessionHandshakeInterceptor {
    private final UserManager userManager;

    @Override
    public boolean beforeHandshake(@NotNull ServerHttpRequest request, // request HTTP ở bước handshake (trước khi nâng cấp WS)
                                   @NotNull ServerHttpResponse response, //  response HTTP ở bước handshake
                                   @NotNull WebSocketHandler wsHandler, // / handler WS sẽ nhận phiên nếu handshake OK
                                   @NotNull Map<String, Object> attributes) // // nơi ta gắn kèm thông tin tuỳ biến vào phiên WS
            throws Exception {
                // Ép kiểu để lấy HttpServletRequest raw
        HttpServletRequest httpServletRequest = ((ServletServerHttpRequest) request).getServletRequest();
                // 1) Thử lấy accessToken từ query param hoặc cookie
        String accessToken = getAccessToken(httpServletRequest);
                // 2) Dùng token để tìm User; nếu hợp lệ → đã đăng nhập
        if (accessToken != null) {
            // 3) Gắn userId vào "attributes" của WebSocket session
            //    Key "CURRENT_USER_ID" sẽ dùng ở các lớp phía sau (SessionManager, Feed, v.v.)
            User user = userManager.getUserByAccessToken(accessToken);
            if (user != null) {
                attributes.put("CURRENT_USER_ID", user.getId());
            }
        }
                // Trả về true để tiếp tục handshake (không chặn)
        return true;
    }
    // Lấy accessToken từ query param hoặc cookie (giống logic ở AuthInterceptor HTTP)
    private String getAccessToken(HttpServletRequest request) {
        String tokenKey = "accessToken";
        //  Ưu tiên: query param ?accessToken=..
        String token = request.getParameter(tokenKey);
        //  Nếu không có, fallback: tìm trong cookies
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
