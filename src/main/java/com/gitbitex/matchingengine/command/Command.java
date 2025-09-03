package com.gitbitex.matchingengine.command;

import lombok.Getter;
import lombok.Setter;

/**
 * Command
 *
 * Layer: Domain Command (Base Class)
 *
 * Nhiệm vụ chính:
 * - Đóng vai trò lớp cơ sở (base class) cho tất cả các command được gửi tới Matching Engine.
 * - Mỗi command đại diện cho một hành động cụ thể trong hệ thống giao dịch
 *   (ví dụ: đặt lệnh, hủy lệnh, nạp tiền, rút tiền...).
 *
 * Thuộc tính:
 * - type: Kiểu command (enum CommandType).
 *      + Giúp phân loại command khi Matching Engine xử lý.
 *      + Ví dụ: PLACE_ORDER, CANCEL_ORDER, DEPOSIT, WITHDRAW...
 *
 * Thành phần sử dụng:
 * - Các lớp con:
 *      + CancelOrderCommand: yêu cầu hủy lệnh.
 *      + PlaceOrderCommand: yêu cầu đặt lệnh (BUY/SELL).
 *      + (các command khác có thể mở rộng sau).
 * - API Layer: tạo command từ request của client.
 * - Kafka Producer: publish command này đến Matching Engine.
 * - Matching Engine: đọc command từ Kafka, kiểm tra type, và xử lý hành động tương ứng.
 *
 * => Đây là lớp trừu tượng hóa cho tất cả các "hành động" trong hệ thống trading,
 *    giúp chuẩn hóa giao tiếp giữa API layer và Matching Engine qua message (Kafka).
 */

@Getter
@Setter
public class Command {
    private CommandType type;
}
