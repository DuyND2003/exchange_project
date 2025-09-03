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
 *
 * Ý nghĩa:
 * - Đảm bảo cơ chế **at-least-once** trong xử lý command.
 * - Cho phép engine phục hồi chính xác đến vị trí cuối cùng đã xử lý,
 *   tránh mất dữ liệu hoặc xử lý trùng lặp command.
 */

@Getter
@Setter
public class CommandEndMessage extends Message {
    private long commandOffset;

    public CommandEndMessage() {
        this.setMessageType(MessageType.COMMAND_END);
    }
}
