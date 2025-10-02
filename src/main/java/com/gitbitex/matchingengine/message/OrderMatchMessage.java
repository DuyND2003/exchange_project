package com.gitbitex.matchingengine.message;

import com.gitbitex.enums.OrderSide;
import lombok.Getter;
import lombok.Setter;

import java.math.BigDecimal;

/** OrderDoneMessage: thông báo lệnh đã kết thúc (FILLED/CANCELED/EXPIRED…),
 *  kèm side, price, remainingSize/funds, userId. */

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
