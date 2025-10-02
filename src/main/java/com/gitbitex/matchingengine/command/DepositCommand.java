package com.gitbitex.matchingengine.command;

import lombok.Getter;
import lombok.Setter;

import java.math.BigDecimal;

/**
 * DepositCommand
 *
 * Nhiệm vụ chính:
 * - Đại diện cho yêu cầu nạp tiền (deposit) của một user vào hệ thống.
 * - Được gửi từ API layer → Kafka → xử lý bởi Account service / Matching Engine để cập nhật số dư.
 */
@Getter
@Setter
public class DepositCommand extends Command {
    private String userId;
    private String currency;
    private BigDecimal amount;
    private String transactionId;

    public DepositCommand() {
        this.setType(CommandType.DEPOSIT);
    }
}
