package com.gitbitex.matchingengine.message;

import com.alibaba.fastjson.JSON;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.common.serialization.Deserializer;

import java.nio.charset.Charset;
/**
 * MatchingEngineMessageDeserializer
 *
 * MatchingEngineMessageDeserializer: Kafka deserializer – đọc byte đầu (messageType), rồi parse JSON phần còn lại thành lớp message tương ứng.
 * 3. Nếu gặp messageType chưa được hỗ trợ → log cảnh báo và parse vào class `Message` chung chung.
 *
 * Vai trò trong hệ thống:
 * - Là “cửa ngõ” để Kafka consumer nhận biết message từ Matching Engine.
 * - Giúp các thread persistence (OrderPersistenceThread, TradePersistenceThread, …)
 *   nhận đúng loại message và xử lý tương ứng (lưu DB, phát WebSocket, cập nhật snapshot).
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


