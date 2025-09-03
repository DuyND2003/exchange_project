package com.gitbitex.matchingengine.message;

import com.gitbitex.matchingengine.Account;
import lombok.Getter;
import lombok.Setter;
/**
 * AccountMessage
 *
 * - Là một loại `Message` được phát sinh từ Matching Engine khi có thay đổi liên quan đến tài khoản (Account).
 * - Chứa thông tin số dư khả dụng (available) và số dư bị giữ (hold) của user.
 *
 * Vai trò trong hệ thống:
 * - Được gửi ra Kafka Log Queue và publish sang Redis Pub/Sub.
 * - `AccountPersistenceThread` tiêu thụ để lưu xuống MongoDB.
 * - `FeedMessageListener` lắng nghe từ Redis để phát real-time qua WebSocket
 *   cho client subscribe kênh `funds`.
 *
 * Ý nghĩa:
 * - Giúp client luôn cập nhật số dư chính xác sau mỗi hành động (nạp tiền, đặt lệnh,
 *   khớp lệnh, hủy lệnh).
 */

@Getter
@Setter
public class AccountMessage extends Message {
    private Account account;

    public AccountMessage() {
        this.setMessageType(MessageType.ACCOUNT);
    }
}
