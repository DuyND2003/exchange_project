package com.gitbitex.matchingengine.command;

import lombok.Getter;
import lombok.Setter;

import java.math.BigDecimal;

/**
 * DepositCommand
 *
 * Layer: Domain Command (Message for Matching Engine / Account Service)
 *
 * Nhiệm vụ chính:
 * - Đại diện cho yêu cầu nạp tiền (deposit) của một user vào hệ thống.
 * - Được gửi từ API layer → Kafka → xử lý bởi Account service / Matching Engine để cập nhật số dư.
 *
 * Thuộc tính:
 * - userId: ID của user thực hiện nạp tiền.
 * - currency: Loại tiền được nạp (ví dụ: USD, BTC, ETH...).
 * - amount: Số lượng nạp.
 * - transactionId: Mã giao dịch (dùng để đối soát, tránh trùng lặp).
 *
 * Hành vi:
 * - Constructor():
 *      + Gọi setType(CommandType.DEPOSIT) để đánh dấu command này thuộc loại DEPOSIT.
 *
 * Thành phần sử dụng:
 * - API Layer (AdminController hoặc DepositController): tạo DepositCommand khi user/admin yêu cầu nạp tiền.
 * - Kafka Producer: publish command này vào Kafka.
 * - AccountPersistenceThread: lắng nghe message, convert → AccountEntity, cập nhật số dư trong DB.
 * - Feed/WebSocket: broadcast cập nhật balance real-time cho client.
 *
 * => Đây là command chuẩn hóa cho hành động nạp tiền,
 *    giúp hệ thống xử lý deposit một cách an toàn, nhất quán và dễ dàng audit thông qua transactionId.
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
