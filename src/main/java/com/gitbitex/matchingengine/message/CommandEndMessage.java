package com.gitbitex.matchingengine.message;

import lombok.Getter;
import lombok.Setter;

/**
 * CommandEndMessage
 *
 * - Là một loại `Message` đánh dấu **kết thúc xử lý một Command** trong Matching Engine.
 * - Chứa `commandOffset` để ghi lại offset của command đã xử lý xong trên Kafka.
 *
 * Vai trò trong hệ thống:
 * - Được `MatchingEngine` gửi ra sau khi hoàn tất thực thi một lệnh (PlaceOrder, CancelOrder, Deposit, PutProduct...).
 * - Giúp `MatchingEngineSnapshotThread` biết command nào đã được xử lý đến,
 *   từ đó lưu snapshot đồng bộ (EngineState) phục vụ khôi phục sau restart.

 */

@Getter
@Setter
public class CommandEndMessage extends Message {
    private long commandOffset;

    public CommandEndMessage() {
        this.setMessageType(MessageType.COMMAND_END);
    }
}
