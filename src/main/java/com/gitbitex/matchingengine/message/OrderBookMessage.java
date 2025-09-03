package com.gitbitex.matchingengine.message;

import lombok.Getter;
import lombok.Setter;

import java.util.Date;

/**
 * OrderBookMessage
 *
 * - Lớp cha trừu tượng cho các sự kiện liên quan đến order book.
 * - Thuộc tính chung:
 *   + productId : cặp giao dịch (vd: BTC-USD).
 *   + sequence  : số thứ tự sự kiện trong luồng order book.
 *   + time      : thời điểm phát sinh sự kiện.
 *   + type      : loại sự kiện (ORDER_RECEIVED, ORDER_OPEN, ORDER_MATCH, ORDER_DONE).
 */
@Getter
@Setter
public class OrderBookMessage {
    private String productId;
    private long sequence;
    private Date time;
    private MessageType type;

    public enum MessageType {
        ORDER_RECEIVED,
        ORDER_OPEN,
        ORDER_MATCH,
        ORDER_DONE,
    }
}
