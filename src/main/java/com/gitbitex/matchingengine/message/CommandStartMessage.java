package com.gitbitex.matchingengine.message;

import com.gitbitex.matchingengine.command.Command;
import lombok.Getter;
import lombok.Setter;
/**
 * CommandStartMessage
 *
 * - Là một loại `Message` đánh dấu **bắt đầu xử lý một Command** trong Matching Engine.
 * - Chứa:
 *   + `command`: chính command đang được thực thi (PlaceOrder, CancelOrder, Deposit...).
 *   + `commandOffset`: offset của command trong Kafka.
 *
 * Vai trò trong hệ thống:
 * - Được gửi ra trước khi engine thực thi logic của command.
 * - Kết hợp với `CommandEndMessage` để xác định phạm vi xử lý đầy đủ của một command.
 * - Giúp `MatchingEngineSnapshotThread` nhận biết trạng thái “đang xử lý command”
 *   → nếu engine crash giữa chừng, có thể rollback/không commit snapshot.
 *
 * Ý nghĩa:
 * - Tạo cơ chế **transaction-like** cho command trong engine.
 * - Đảm bảo sự toàn vẹn: mỗi command đều được bao quanh bởi cặp
 *   `CommandStartMessage` và `CommandEndMessage`.
 */

@Getter
@Setter
public class CommandStartMessage extends Message {
    private Command command;
    private long commandOffset;

    public CommandStartMessage() {
        this.setMessageType(MessageType.COMMAND_START);
    }
}
