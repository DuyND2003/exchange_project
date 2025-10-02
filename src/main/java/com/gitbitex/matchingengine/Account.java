package com.gitbitex.matchingengine;

import lombok.Getter;
import lombok.Setter;

import java.math.BigDecimal;

// Account: lưu trạng thái tài khoản user
// - available: số dư có thể dùng
// - hold: số dư bị giữ để đặt lệnh
// -> Mục đích: đảm bảo tính chính xác số dư, phục hồi số dư khi hệ thống restart
@Getter
@Setter
public class Account implements Cloneable {
    private String id;
    private String userId;
    private String currency;
    private BigDecimal available;
    private BigDecimal hold;

    @Override
    public Account clone() {
        try {
            return (Account) super.clone();
        } catch (CloneNotSupportedException e) {
            throw new AssertionError();
        }
    }
}
