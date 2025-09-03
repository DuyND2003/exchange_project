package com.gitbitex.openapi.controller;

import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
/**
 * CodeController
 *
 * REST API demo/placeholder cho endpoint `/api/codes`.
 *
 * Endpoint:
 * - POST /api/codes: hiện tại luôn ném RuntimeException("123456").
 *
 * Ý nghĩa:
 * - Controller này có vẻ chỉ dùng để test exception flow hoặc placeholder cho tính năng "code" sau này.
 * - Khi triển khai thực tế, có thể thay thế bằng logic sinh/verify code (OTP, invite code, v.v...).
 */
@RestController
@RequestMapping("/api")
public class CodeController {

    @PostMapping("/codes")
    public void getCode() {
        throw new RuntimeException("123456");
    }

}
