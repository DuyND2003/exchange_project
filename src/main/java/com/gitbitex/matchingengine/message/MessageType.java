package com.gitbitex.matchingengine.message;

import lombok.Getter;

/**
 * MessageType
 *
 * - Enum định nghĩa các loại message trong hệ thống Matching Engine.
 * - Mỗi type được ánh xạ sang một `byteValue` để serialize/deserialize khi truyền qua Kafka.
 *   + ACCOUNT        → cập nhật tài khoản (balance, hold).
 *   + PRODUCT        → thông tin sản phẩm (cặp giao dịch).
 *   + ORDER          → trạng thái lệnh (open, filled, cancelled...).
 *   + TRADE          → giao dịch khớp lệnh.
 *   + COMMAND_START  → bắt đầu xử lý một command.
 *   + COMMAND_END    → kết thúc xử lý một command.
 * - Dùng trong `MessageSerializer` và `MatchingEngineMessageDeserializer` để
 * đóng/mở gói tin chính xác theo loại message.
 */
@Getter
public enum MessageType {
    ACCOUNT((byte) 1),
    PRODUCT((byte) 2),
    ORDER((byte) 3),
    TRADE((byte) 4),
    COMMAND_START((byte) 5),
    COMMAND_END((byte) 6);

    private final byte byteValue;

    MessageType(byte value) {
        this.byteValue = value;
    }

    public static MessageType valueOfByte(byte b) {
        for (MessageType type : MessageType.values()) {
            if (b == type.byteValue) {
                return type;
            }
        }
        throw new RuntimeException("Unknown byte: " + b);
    }

}
