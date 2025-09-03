package com.gitbitex.matchingengine.message;

import com.gitbitex.matchingengine.Trade;
import lombok.Getter;
import lombok.Setter;
/**
 * TradeMessage
 *
 * - Thuộc nhóm `Message`, đại diện cho một giao dịch (trade) đã khớp.
 * - Chứa đối tượng `Trade` với chi tiết: giá, khối lượng, bên mua/bán, maker/taker orderId, thời gian, v.v.
 * - Được khởi tạo với messageType = TRADE.
 */
@Getter
@Setter
public class TradeMessage extends Message {
    private Trade trade;

    public TradeMessage() {
        this.setMessageType(MessageType.TRADE);
    }
}
