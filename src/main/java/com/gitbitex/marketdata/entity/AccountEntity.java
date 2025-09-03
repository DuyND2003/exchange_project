package com.gitbitex.marketdata.entity;

import lombok.Getter;
import lombok.Setter;

import java.math.BigDecimal;
import java.util.Date;

@Getter
@Setter
// Đại diện cho bảng "accounts" trong database
// Lưu thông tin số dư (balance) của 1 user theo từng loại tài sản (currency)
public class AccountEntity {
    private String id;
    private Date createdAt;
    private Date updatedAt;
    // Khóa ngoại: ID của user sở hữu account này
    private String userId;
    // Loại tiền tệ: ví dụ BTC, ETH, USDT, VND...
    private String currency;
    // Số dư đang bị khóa (ví dụ: đặt lệnh chưa khớp thì bị “hold” lại)
    private BigDecimal hold;
    // Số dư khả dụng (có thể rút hoặc đặt lệnh mới)
    private BigDecimal available;
}
/*
Khi user nạp tiền, available tăng.
Khi user đặt lệnh, một phần available bị chuyển sang hold để đảm bảo không dùng chồng.
Khi lệnh khớp hoặc hủy, hệ thống sẽ điều chỉnh lại hold và available.
Khi user rút tiền, available giảm đi.
 */
