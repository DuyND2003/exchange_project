package com.gitbitex.openapi.controller;

import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.Map;
/**
 * ConfigController
 *
 * REST API để trả về cấu hình hệ thống cho client.
 *
 * Endpoint:
 * - GET /configs: hiện tại trả null (chưa implement).
 *
 * Ý nghĩa:
 * - Thường dùng để client lấy thông tin cấu hình chung (ví dụ: danh sách currency hỗ trợ,
 *   phí giao dịch, version app, thông tin hiển thị...).
 * - Hiện tại chỉ là placeholder, cần được implement logic thực tế.
 */
@RestController
public class ConfigController {

    @GetMapping("/configs")
    public Map<String, Object> getConfigs() {
        return null;
    }

}
