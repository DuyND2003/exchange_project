package com.gitbitex.openapi;

import com.gitbitex.marketdata.entity.User;
import com.gitbitex.marketdata.manager.UserManager;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Component;
import org.springframework.web.servlet.HandlerInterceptor;

import javax.servlet.http.Cookie;
import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;


/**
 * Interceptor cho việc xác thực người dùng dựa trên accessToken.
 *
 * - Được Spring Web MVC gọi trước khi request đến controller (@RestController).
 * - Nhiệm vụ:
 *   + Lấy accessToken từ query parameter hoặc cookie.
 *   + Nếu có token → gọi UserManager để lấy User tương ứng.
 *   + Gắn "currentUser" và "accessToken" vào request attribute,
 *     để controller có thể sử dụng sau này.
 *
 * Lưu ý:
 * - Interceptor này KHÔNG chặn request nếu không có token (luôn return true).
 *   Nghĩa là request không có token vẫn đi vào controller (có thể cho phép anonymous).
 */
@Component
@RequiredArgsConstructor
public class AuthInterceptor implements HandlerInterceptor {
    private final UserManager userManager; // Quản lý user, cung cấp hàm getUserByAccessToken()

    @Override
    public boolean preHandle(HttpServletRequest request, HttpServletResponse response, Object handler) {
        // Tìm accessToken trong request
        String accessToken = getAccessToken(request);
        if (accessToken != null) {
            // Nếu có token → lấy User từ UserManager
            User user = userManager.getUserByAccessToken(accessToken);

            // Gắn thông tin vào request để các layer sau có thể dùng
            request.setAttribute("currentUser", user);
            request.setAttribute("accessToken", accessToken);
        }
        return true;
    }
    // Ưu tiên lấy accessToken từ query param, nếu không có thì lấy từ cookie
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
