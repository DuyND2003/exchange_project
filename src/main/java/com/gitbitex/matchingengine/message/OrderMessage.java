package com.gitbitex.matchingengine.message;

import com.gitbitex.matchingengine.Order;
import lombok.Getter;
import lombok.Setter;


/**
 * OrderMessage
 *
 * - Thuộc nhóm `Message`, dùng để phát đi trạng thái cập nhật của một lệnh.
 * - Chứa:
 *   + orderBookSequence: số thứ tự của order book tại thời điểm này.
 *   + order            : đối tượng `Order` với trạng thái hiện tại (RECEIVED, OPEN, FILLED, CANCELLED...).
 * - Được khởi tạo với messageType = ORDER.
 */
@Getter
@Setter
public class OrderMessage extends Message {
    private long orderBookSequence;
    private Order order;

    public OrderMessage() {
        this.setMessageType(MessageType.ORDER);
    }
}
