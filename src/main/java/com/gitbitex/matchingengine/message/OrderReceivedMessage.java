package com.gitbitex.matchingengine.message;

import com.gitbitex.enums.OrderSide;
import com.gitbitex.enums.OrderType;
import lombok.Getter;
import lombok.Setter;

import java.math.BigDecimal;
import java.util.Date;


/**
 * OrderReceivedMessage
 *
 * - Thuộc nhóm `OrderBookMessage`, phát đi khi hệ thống **nhận** một lệnh mới từ user.
 * - Chứa thông tin đầy đủ ban đầu của lệnh:
 *   + orderId, userId, giá, size, funds, side, orderType, clientOid, time.
 * - Được khởi tạo với type = ORDER_RECEIVED.
 */
@Getter
@Setter
public class OrderReceivedMessage extends OrderBookMessage {
    private String orderId;
    private String userId;
    private BigDecimal size;
    private BigDecimal price;
    private BigDecimal funds;
    private OrderSide side;
    private OrderType orderType;
    private String clientOid;
    private Date time;

    public OrderReceivedMessage() {
        this.setType(MessageType.ORDER_RECEIVED);
    }
}

