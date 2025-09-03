package com.gitbitex.matchingengine.command;

import lombok.Getter;

/**
 * CommandType
 *
 * Layer: Domain Enum (Command Classification)
 *
 * Nhiệm vụ chính:
 * - Xác định loại command được gửi/nhận trong hệ thống trading.
 * - Mỗi loại command tương ứng với một hành động cụ thể trong sàn giao dịch.
 * - Cung cấp byteValue để encode/decode khi truyền qua Kafka.
 *
 * Các giá trị:
 * - PLACE_ORDER (1): Yêu cầu đặt lệnh mới (BUY/SELL).
 * - CANCEL_ORDER (2): Yêu cầu hủy một lệnh đang mở.
 * - DEPOSIT (3): Nạp tiền vào tài khoản.
 * - WITHDRAWAL (4): Rút tiền khỏi tài khoản.
 * - PUT_PRODUCT (5): Thêm sản phẩm/cặp giao dịch mới vào hệ thống.
 *
 * Hành vi:
 * - valueOfByte(byte b):
 *      + Trả về CommandType tương ứng với byteValue.
 *      + Nếu byte không hợp lệ → throw RuntimeException.
 *
 * Thành phần sử dụng:
 * - CommandSerializer: gán command.getType().getByteValue() làm byte đầu tiên trong payload gửi Kafka.
 * - CommandDeserializer: đọc byte đầu tiên từ payload Kafka → xác định CommandType → parse đúng subclass.
 * - Các class con của Command (PlaceOrderCommand, CancelOrderCommand, DepositCommand...).
 *
 * => Đây là enum định nghĩa chuẩn giao tiếp cho toàn bộ hệ thống,
 *    đảm bảo mỗi command có một mã byte duy nhất để serialize/deserialize nhanh chóng
 *    khi đi qua Kafka và Matching Engine.
 */

@Getter
public enum CommandType {
    PLACE_ORDER((byte) 1),
    CANCEL_ORDER((byte) 2),
    DEPOSIT((byte) 3),
    WITHDRAWAL((byte) 4),
    PUT_PRODUCT((byte) 5);

    private final byte byteValue;

    CommandType(byte value) {
        this.byteValue = value;
    }

    public static CommandType valueOfByte(byte b) {
        for (CommandType type : CommandType.values()) {
            if (b == type.byteValue) {
                return type;
            }
        }
        throw new RuntimeException("Unknown byte: " + b);
    }
}
