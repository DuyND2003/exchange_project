package com.gitbitex.matchingengine.command;

import com.alibaba.fastjson.JSON;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.common.serialization.Deserializer;

import java.nio.charset.Charset;
/*
 * CommandDeserializer
 *
 * Layer: Infrastructure (Kafka Serialization/Deserialization)
 *
 * Nhiệm vụ chính:
 * - Giải mã (deserialize) message Kafka từ dạng byte[] → Command object cụ thể.
 * - Dựa vào byte đầu tiên trong payload (commandType) để xác định subclass cần parse.
 *
 * Hành vi:
 * - deserialize(topic, bytes):
 *      + Đọc byte[0] → CommandType (enum).
 *      + switch-case theo commandType:
 *          * PUT_PRODUCT → parse thành PutProductCommand.
 *          * DEPOSIT → parse thành DepositCommand.
 *          * PLACE_ORDER → parse thành PlaceOrderCommand.
 *          * CANCEL_ORDER → parse thành CancelOrderCommand.
 *          * default → parse thành Command (generic).
 *      + Sử dụng JSON.parseObject với offset 1 (bỏ qua byte đầu tiên đã chứa type).
 *      + Nếu lỗi parse → throw RuntimeException với thông tin raw bytes.
 *
 * Thành phần sử dụng:
 * - KafkaConsumer<Command>: dùng deserializer này để tự động chuyển byte[] message từ Kafka → Command object.
 * - Matching Engine: xử lý command sau khi deserialize.
 * - Các Command cụ thể: PutProductCommand, DepositCommand, PlaceOrderCommand, CancelOrderCommand...
 *
 * => Đây là một phần quan trọng trong pipeline Kafka:
 *    + Đảm bảo command được decode đúng type trước khi gửi vào logic Matching Engine.
 *    + Cho phép mở rộng dễ dàng khi bổ sung thêm command mới (chỉ cần thêm case trong switch).
 */

@Slf4j
public class CommandDeserializer implements Deserializer<Command> {
    @Override
    public Command deserialize(String topic, byte[] bytes) {
        try {
            CommandType commandType = CommandType.valueOfByte(bytes[0]);
            return switch (commandType) {
                case PUT_PRODUCT ->
                        JSON.parseObject(bytes, 1, bytes.length - 1, Charset.defaultCharset(), PutProductCommand.class);
                case DEPOSIT ->
                        JSON.parseObject(bytes, 1, bytes.length - 1, Charset.defaultCharset(), DepositCommand.class);
                case PLACE_ORDER -> JSON.parseObject(bytes, 1, bytes.length - 1, Charset.defaultCharset(),
                        PlaceOrderCommand.class);
                case CANCEL_ORDER -> JSON.parseObject(bytes, 1, bytes.length - 1, Charset.defaultCharset(),
                        CancelOrderCommand.class);
                default -> {
                    logger.warn("Unhandled order message type: {}", commandType);
                    yield JSON.parseObject(bytes, 1, bytes.length - 1, Charset.defaultCharset(),
                            Command.class);
                }
            };
        } catch (Exception e) {
            throw new RuntimeException("deserialize error: " + new String(bytes), e);
        }
    }
}

