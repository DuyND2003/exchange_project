package com.gitbitex.matchingengine.message;

import com.gitbitex.matchingengine.Order;
import lombok.Getter;
import lombok.Setter;


/** OrderMessage: bản tin trạng thái lệnh (order snapshot) từ engine để persist và
 * đẩy UI “My Orders”; có orderBookSequence + Order chi tiết. */

@Getter
@Setter
public class OrderMessage extends Message {
    private long orderBookSequence;
    private Order order;

    public OrderMessage() {
        this.setMessageType(MessageType.ORDER);
    }
}
