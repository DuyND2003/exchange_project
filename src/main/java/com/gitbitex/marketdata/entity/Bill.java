package com.gitbitex.marketdata.entity;

import lombok.Getter;
import lombok.Setter;

import java.math.BigDecimal;
import java.util.Date;

/*
Mỗi lần tài khoản thay đổi (giao dịch khớp, nạp, rút, phí) → tạo 1 Bill.
Đây giống sổ kế toán, giúp audit số dư của user.
 */
@Getter
@Setter
public class Bill {
    private String id;
    private Date createdAt;
    private Date updatedAt;
    private String userId;
    private String currency;
    private BigDecimal holdIncrement;     // Biến động phần hold (âm = giải phóng, dương = khóa thêm)
    private BigDecimal availableIncrement;     // Biến động phần available (âm = trừ, dương = cộng)
    private String type;  // Loại biến động: FEE / TRADE / DEPOSIT / WITHDRAW / ADJUST...
    private boolean settled;     // Đánh dấu đã tất toán hay chưa
    private String notes;     // Ghi chú thêm, ví dụ "Deposit from bank", "Trade fee"

}

