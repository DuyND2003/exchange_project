package com.gitbitex.matchingengine.message;

import com.alibaba.fastjson.JSON;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.common.serialization.Deserializer;

import java.nio.charset.Charset;
/**
 * MatchingEngineMessageDeserializer
 *
 * - Deserializer cho Kafka Consumer: chuyển từ `byte[]` đọc từ topic Kafka → object `Message` (đúng subclass).
 * - Quy ước:
 *   + `bytes[0]` = `MessageType` (COMMAND_START, COMMAND_END, ACCOUNT, PRODUCT, ORDER, TRADE, …).
 *   + `bytes[1..]` = JSON payload của message, sẽ được parse sang class tương ứng.
 *
 * Cơ chế hoạt động:
 * 1. Đọc byte đầu tiên → xác định loại `MessageType`.
 * 2. Dựa trên `MessageType`, parse JSON còn lại vào class tương ứng (`CommandStartMessage`, `OrderMessage`, `TradeMessage`, …).
 * 3. Nếu gặp messageType chưa được hỗ trợ → log cảnh báo và parse vào class `Message` chung chung.
 *
 * Vai trò trong hệ thống:
 * - Là “cửa ngõ” để Kafka consumer nhận biết message từ Matching Engine.
 * - Giúp các thread persistence (OrderPersistenceThread, TradePersistenceThread, …)
 *   nhận đúng loại message và xử lý tương ứng (lưu DB, phát WebSocket, cập nhật snapshot).
 *
 * Ý nghĩa:
 * - Chuẩn hóa việc deserialize, đảm bảo mọi message ra từ Matching Engine
 *   đều được hiểu và xử lý đúng.
 * - Giúp hệ thống dễ mở rộng khi thêm `MessageType` mới (chỉ cần bổ sung case).
 */

@Slf4j
public class MatchingEngineMessageDeserializer implements Deserializer<Message> {

    @Override
    public Message deserialize(String topic, byte[] bytes) {
        try {
            MessageType messageType = MessageType.valueOfByte(bytes[0]);

            switch (messageType) {
                case COMMAND_START:
                    return JSON.parseObject(bytes, 1, bytes.length - 1, Charset.defaultCharset(), CommandStartMessage.class);

                case COMMAND_END:
                    return JSON.parseObject(bytes, 1, bytes.length - 1, Charset.defaultCharset(), CommandEndMessage.class);

                case ACCOUNT:
                    return JSON.parseObject(bytes, 1, bytes.length - 1, Charset.defaultCharset(), AccountMessage.class);

                case PRODUCT:
                    return JSON.parseObject(bytes, 1, bytes.length - 1, Charset.defaultCharset(), ProductMessage.class);

                case ORDER:
                    return JSON.parseObject(bytes, 1, bytes.length - 1, Charset.defaultCharset(), OrderMessage.class);

                case TRADE:
                    return JSON.parseObject(bytes, 1, bytes.length - 1, Charset.defaultCharset(), TradeMessage.class);

                default:
                    logger.warn("Unhandled order message type: {}", messageType);
                    return JSON.parseObject(bytes, 1, bytes.length - 1, Charset.defaultCharset(), Message.class);
            }
        } catch (Exception e) {
            throw new RuntimeException("deserialize error: " + new String(bytes), e);
        }
    }
}


