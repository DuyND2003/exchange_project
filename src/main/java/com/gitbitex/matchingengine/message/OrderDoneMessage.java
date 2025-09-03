package com.gitbitex.matchingengine.message;

import com.gitbitex.enums.OrderSide;
import com.gitbitex.enums.OrderType;
import lombok.Getter;
import lombok.Setter;

import java.math.BigDecimal;

/**
 * OrderDoneMessage
 *
 * - Message cụ thể khi một order kết thúc (done).
 * - Lưu lại thông tin orderId, khối lượng còn lại, giá, side, type, userId và lý do done.
 * - Được tạo với type = ORDER_DONE.
 */
@Getter
@Setter
public class OrderDoneMessage extends OrderBookMessage {
    private String orderId;
    private BigDecimal remainingSize;
    private BigDecimal remainingFunds;
    private BigDecimal price;
    private OrderSide side;
    private OrderType orderType;
    private String doneReason;
    private String userId;

    public OrderDoneMessage() {
        this.setType(MessageType.ORDER_DONE);
    }
}
