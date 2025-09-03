package com.gitbitex.matchingengine.command;

import com.gitbitex.AppProperties;
import com.gitbitex.middleware.kafka.KafkaProperties;
import org.apache.kafka.clients.producer.Callback;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.stereotype.Component;

import java.util.Properties;
/**
 * MatchingEngineCommandProducer
 *
 * Layer: Infrastructure (Kafka Producer)
 *
 * Nhiệm vụ chính:
 * - Đóng vai trò producer gửi Command từ API layer tới Matching Engine qua Kafka.
 * - Đảm bảo cấu hình producer an toàn (idempotence, retries, compression, batching).
 *
 * Hành vi:
 * - send(command, callback):
 *      + Đóng gói Command thành ProducerRecord với topic = appProperties.getMatchingEngineCommandTopic().
 *      + Gửi record qua kafkaProducer kèm callback (xử lý khi thành công/thất bại).
 *
 * - kafkaProducer():
 *      + Khởi tạo KafkaProducer với cấu hình tối ưu cho hệ thống trading:
 *          * bootstrap.servers: từ KafkaProperties.
 *          * key.serializer: StringSerializer.
 *          * value.serializer: CommandSerializer (custom).
 *          * compression.type=zstd → giảm băng thông, tăng throughput.
 *          * retries=max int → retry gần như vô hạn nếu lỗi tạm thời.
 *          * linger.ms=100, batch.size=32KB → tối ưu batching.
 *          * enable.idempotence=true → đảm bảo không bị gửi trùng message.
 *          * max.in.flight.requests.per.connection=5 → kết hợp với idempotence để giữ thứ tự.
 *          * acks=all → yêu cầu Kafka cluster xác nhận đầy đủ trước khi coi là thành công.
 *
 * Thành phần sử dụng:
 * - API Layer (OrderController, AccountController, ProductController…): tạo Command và gửi qua producer này.
 * - Matching Engine: consumer sẽ đọc Command từ topic để xử lý logic (place order, cancel order, deposit…).
 *
 * => Đây là entry point cho mọi command đi vào Matching Engine.
 *    + Đảm bảo giao tiếp Kafka an toàn, chính xác, không mất/không trùng lệnh.
 *    + Giúp decouple API service và Matching Engine (chỉ cần giao tiếp qua Kafka topic).
 */

@Component
public class MatchingEngineCommandProducer {
    private final AppProperties appProperties;
    private final KafkaProperties kafkaProperties;
    private final KafkaProducer<String, Command> kafkaProducer;

    public MatchingEngineCommandProducer(AppProperties appProperties, KafkaProperties kafkaProperties) {
        this.appProperties = appProperties;
        this.kafkaProperties = kafkaProperties;
        this.kafkaProducer = kafkaProducer();
    }

    public void send(Command command, Callback callback) {
        ProducerRecord<String, Command> record = new ProducerRecord<>(appProperties.getMatchingEngineCommandTopic(), command);
        kafkaProducer.send(record, callback);
    }

    public KafkaProducer<String, Command> kafkaProducer() {
        Properties properties = new Properties();
        properties.put("bootstrap.servers", kafkaProperties.getBootstrapServers());
        properties.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        properties.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, CommandSerializer.class.getName());
        properties.put("compression.type", "zstd");
        properties.put("retries", 2147483647);
        properties.put("linger.ms", 100);
        properties.put("batch.size", 16384 * 2);
        properties.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true"); //Important, prevent message duplication
        properties.put("max.in.flight.requests.per.connection", 5); // Must be less than or equal to 5
        properties.put(ProducerConfig.ACKS_CONFIG, "all");
        return new KafkaProducer<>(properties);
    }
}
