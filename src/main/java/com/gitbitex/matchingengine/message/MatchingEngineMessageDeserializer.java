package com.gitbitex.matchingengine.message;

import com.alibaba.fastjson.JSON;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.common.serialization.Deserializer;

import java.nio.charset.Charset;

@Slf4j
// Deserializer cho Kafka consumer: chuyển từ byte[] đọc được trên topic → object Message (đúng subclass)
public class MatchingEngineMessageDeserializer implements Deserializer<Message> {

    @Override
    public Message deserialize(String topic, byte[] bytes) {
        try {
            // Byte đầu tiên trong message cho biết messageType (COMMAND_START, ORDER, TRADE,...)
            MessageType messageType = MessageType.valueOfByte(bytes[0]);

            // Dựa vào messageType → parse JSON từ byte[1..] (bỏ qua byte[0] vì là type)
            switch (messageType) {
                case COMMAND_START:
                    return JSON.parseObject(
                            bytes,              // mảng byte đọc được từ Kafka
                            1,                  // offset = 1 (bỏ qua byte[0], vì byte đầu tiên là MessageType)
                            bytes.length - 1,   // độ dài dữ liệu JSON (tính từ offset đến hết mảng)
                            Charset.defaultCharset(),  // charset để decode byte → chuỗi (thường là UTF-8)
                            CommandStartMessage.class  // class đích để parse JSON vào
                    );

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
                    // Nếu gặp messageType chưa xử lý → log cảnh báo và parse thành Message chung chung
                    logger.warn("Unhandled order message type: {}", messageType);
                    return JSON.parseObject(bytes, 1, bytes.length - 1, Charset.defaultCharset(), Message.class);
            }
        } catch (Exception e) {
            // Nếu parse thất bại → quăng RuntimeException, để thread biết có lỗi
            throw new RuntimeException("deserialize error: " + new String(bytes), e);
        }
    }
}

