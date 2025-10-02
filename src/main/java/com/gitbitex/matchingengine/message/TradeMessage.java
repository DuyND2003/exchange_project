package com.gitbitex.matchingengine.message;

import com.gitbitex.matchingengine.Trade;
import lombok.Getter;
import lombok.Setter;
/**
 * TradeMessage
  *TradeMessage: bản tin log “trade toàn cục” (khớp lệnh) – dùng để persist lịch sử trade và phát kênh match.
 */
@Getter
@Setter
public class TradeMessage extends Message {
    private Trade trade;

    public TradeMessage() {
        this.setMessageType(MessageType.TRADE);
    }
}
