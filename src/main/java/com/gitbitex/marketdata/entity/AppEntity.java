package com.gitbitex.marketdata.entity;

import lombok.Getter;
import lombok.Setter;

import java.util.Date;

@Getter
@Setter
// Đại diện cho bảng "apps" trong database
// Lưu thông tin API Key (ứng dụng bên ngoài kết nối vào hệ thống của user)
public class AppEntity {
    private String id;
    private Date createdAt;
    private Date updatedAt;
    private String userId;
    private String name; // Tên app (ví dụ: "myTradingBot", "mobileApp", "partnerSystem")
    private String accessKey;  // Public access key (giống API key mà client sẽ gửi kèm request)
    private String secretKey; // Secret key (chỉ server biết, dùng để ký request HMAC/sha256)
    // Không bao giờ trả về public, đảm bảo tính bảo mật
}
