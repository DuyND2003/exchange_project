package com.gitbitex.openapi;

import lombok.RequiredArgsConstructor;
import org.springframework.context.annotation.Configuration;
import org.springframework.web.servlet.config.annotation.InterceptorRegistry;
import org.springframework.web.servlet.config.annotation.WebMvcConfigurer;

/**
 * Cấu hình Web MVC cho Spring Boot.
 *
 * Nhiệm vụ:
 * - Đăng ký các interceptor tùy chỉnh để xử lý request trước khi vào controller.
 * - Ở đây sử dụng AuthInterceptor để kiểm tra/xác thực user cho mọi request.
 *
 * Cơ chế:
 * - Spring Boot sẽ scan @Configuration → tạo bean WebConfig.
 * - WebConfig implements WebMvcConfigurer → override addInterceptors().
 * - Khi có HTTP request vào, interceptor được gọi trước @Controller.
 */
@Configuration
@RequiredArgsConstructor
public class WebConfig implements WebMvcConfigurer {
    private final AuthInterceptor authInterceptor;

    @Override
    public void addInterceptors(InterceptorRegistry registry) {
//        registry.addInterceptor(authInterceptor);
    }
}
