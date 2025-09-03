package com.gitbitex.matchingengine.command;

import com.alibaba.fastjson.JSON;
import org.apache.kafka.common.serialization.Serializer;

/**
 * CommandSerializer
 *
 * Layer: Infrastructure (Kafka Serialization/Deserialization)
 *
 * Nhiệm vụ chính:
 * - Chuyển đổi Command object → byte[] để publish vào Kafka.
 * - Đóng gói dữ liệu theo định dạng:
 *      + Byte đầu tiên: mã định danh loại command (CommandType).
 *      + Các byte tiếp theo: JSON serialization của Command object.
 *
 * Hành vi:
 * - serialize(String topic, Command command):
 *      + Serialize command → jsonBytes (dùng JSON.toJSONBytes).
 *      + Tạo mảng messageBytes với độ dài = jsonBytes.length + 1.
 *      + Gán messageBytes[0] = command.getType().getByteValue().
 *      + Copy jsonBytes vào từ vị trí index 1 trở đi.
 *      + Trả về messageBytes để gửi Kafka producer.
 *
 * Thành phần sử dụng:
 * - KafkaProducer<Command>: dùng serializer này để encode Command trước khi gửi.
 * - Các command cụ thể (PlaceOrderCommand, CancelOrderCommand, DepositCommand, PutProductCommand...).
 * - Matching Engine: sẽ nhận byte[] này từ Kafka và decode lại bằng CommandDeserializer.
 *
 * => Đây là bước đầu tiên trong pipeline Kafka:
 *    + Chuẩn hóa format dữ liệu gửi vào Kafka (type byte + JSON payload).
 *    + Giúp hệ thống Matching Engine có thể phân biệt command nhanh chóng,
 *      đồng thời giữ nguyên payload JSON để parse chi tiết.
 */

public class CommandSerializer implements Serializer<Command> {
    @Override
    public byte[] serialize(String s, Command command) {
        byte[] jsonBytes = JSON.toJSONBytes(command);
        byte[] messageBytes = new byte[jsonBytes.length + 1];
        messageBytes[0] = command.getType().getByteValue();
        System.arraycopy(jsonBytes, 0, messageBytes, 1, jsonBytes.length);
        return messageBytes;
    }
}
