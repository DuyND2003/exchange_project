package com.gitbitex.matchingengine.message;

import com.gitbitex.enums.OrderSide;
import lombok.Getter;
import lombok.Setter;

import java.math.BigDecimal;

/**
 * OrderOpenMessage
 *
 * - Thuộc nhóm `OrderBookMessage`, đại diện cho sự kiện một lệnh đã được mở trong sổ lệnh.
 * - Chứa các thông tin:
 *   + orderId, userId, giá, khối lượng còn lại và hướng giao dịch (side).
 * - Được khởi tạo với type = ORDER_OPEN.
 */
@Getter
@Setter
public class OrderOpenMessage extends OrderBookMessage {
    private String orderId;
    private BigDecimal remainingSize;
    private BigDecimal price;
    private OrderSide side;
    private String userId;

    public OrderOpenMessage() {
        this.setType(MessageType.ORDER_OPEN);
    }

}
