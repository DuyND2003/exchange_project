package com.gitbitex.matchingengine.message;

import com.gitbitex.enums.OrderSide;
import lombok.Getter;
import lombok.Setter;

import java.math.BigDecimal;

/**
 * OrderMatchMessage
 *
 * - Thuộc nhóm `OrderBookMessage`, đại diện cho sự kiện một lệnh được khớp (match).
 * - Chứa chi tiết trade:
 *   + tradeId, orderId của taker & maker, userId của cả hai.
 *   + thông tin giá, khối lượng, số tiền và hướng giao dịch (side).
 * - Được khởi tạo với type = ORDER_MATCH.
 */
@Getter
@Setter
public class OrderMatchMessage extends OrderBookMessage {
    private String productId;
    private long sequence;
    private long tradeId;
    private String takerOrderId;
    private String makerOrderId;
    private String takerUserId;
    private String makerUserId;
    private OrderSide side;
    private BigDecimal price;
    private BigDecimal size;
    private BigDecimal funds;

    public OrderMatchMessage() {
        this.setType(MessageType.ORDER_MATCH);
    }

}
