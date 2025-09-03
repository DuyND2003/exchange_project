package com.gitbitex.matchingengine.message;

import lombok.Getter;
import lombok.Setter;

/**
 * Message
 *
 * - Lớp cha (base class) cho tất cả các message trong hệ thống.
 * - Chứa:
 *   + `sequence`: số thứ tự toàn cục của message (tăng dần).
 *   + `messageType`: loại message (ORDER, TRADE, ACCOUNT, ...).
 * - Được kế thừa bởi các message cụ thể như `OrderMessage`, `TradeMessage`, `AccountMessage`, ...
 */
@Getter
@Setter
public class Message {
    private long sequence;
    private MessageType messageType;
}
