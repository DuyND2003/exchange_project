package com.gitbitex.matchingengine.command;

import lombok.Getter;
import lombok.Setter;

/**
 * CancelOrderCommand
 *
 * Layer: Domain Command (Message for Matching Engine)
 *
 * Nhiệm vụ chính:
 * - Đại diện cho yêu cầu hủy một lệnh giao dịch (Order) cụ thể.
 * - Được gửi từ API layer → Kafka → Matching Engine để xử lý.
 *
 * Thuộc tính:
 * - productId: ID của cặp giao dịch (ví dụ: BTC-USD) mà lệnh thuộc về.
 * - orderId: ID của lệnh cần hủy.
 *
 * Hành vi:
 * - Constructor(): Gọi setType(CommandType.CANCEL_ORDER) để đánh dấu đây là command hủy lệnh.
 *
 * Thành phần sử dụng:
 * - API Layer (OrderController): khi user gửi request hủy lệnh → tạo CancelOrderCommand.
 * - Kafka Producer: publish command này vào topic để Matching Engine tiêu thụ.
 * - Matching Engine: nhận CancelOrderCommand, tìm order tương ứng trong OrderBook, và thực hiện hủy.
 *
 * => Đây là một command pattern đơn giản,
 *    giúp tách biệt rõ ràng giữa hành động hủy lệnh (Cancel) và các loại command khác (PlaceOrder, Match…),
 *    đồng thời chuẩn hóa giao tiếp qua Kafka trong hệ thống giao dịch.
 */

@Getter
@Setter
public class CancelOrderCommand extends Command {
    private String productId;
    private String orderId;

    public CancelOrderCommand() {
        this.setType(CommandType.CANCEL_ORDER);
    }
}
