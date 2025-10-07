package com.gitbitex.matchingengine;

import com.gitbitex.AppProperties;
import com.gitbitex.matchingengine.command.Command;
import com.gitbitex.middleware.kafka.KafkaConsumerThread;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;

import java.time.Duration;
import java.util.Collection;
import java.util.Collections;

@Slf4j

// MatchingEngineThread chính là cầu nối giữa Kafka (command topic) và RAM (MatchingEngine).
// Lệnh user gửi (qua REST API → producer Kafka) → được consumer ở đây nhận và xử lý theo đúng thứ tự offset.
//Khi restart, engine không chạy sai → dùng snapshot offset để resume từ đúng điểm dừng.
//RAM xử lý cực nhanh, DB cập nhật qua Kafka message async.// ConsumerRebalanceListener: interface Kafka, để xử lý khi Kafka phân chia lại partition (assign / revoke).
// KafkaConsumerThread<String, Command>: lớp cha bọc Kafka Consumer, generic key là String, value là Command
public class MatchingEngineThread extends KafkaConsumerThread<String, Command>
        implements ConsumerRebalanceListener {
    private final AppProperties appProperties;
    private final MatchingEngineLoader matchingEngineLoader; // dùng để lấy MatchingEngine đã chuẩn bị sẵn từ snapshot.
    private MatchingEngine matchingEngine; //instance đang dùng để xử lý lệnh realtime.

    // Khi tạo thread này, truyền vào:
    //KafkaConsumer (subscribed tới topic command).
    //MatchingEngineLoader (lấy engine từ snapshot).
    //AppProperties (lấy tên topic).
    public MatchingEngineThread(KafkaConsumer<String, Command> consumer, MatchingEngineLoader matchingEngineLoader,
                                AppProperties appProperties) {
        super(consumer, logger);
        this.appProperties = appProperties;
        this.matchingEngineLoader = matchingEngineLoader;

    }

    // Kafka có cơ chế rebalance: khi cluster thay đổi consumer group → partition có thể bị lấy lại.
    @Override
    public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
        for (TopicPartition partition : partitions) {
            logger.warn("partition revoked: {}", partition.toString());
        }
    }

    // Khi Kafka gán partition mới cho consumer:
    @Override
    public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
        for (TopicPartition partition : partitions) {
            //  // Lấy MatchingEngine đã chuẩn bị sẵn từ snapshot
            logger.info("partition assigned: {}", partition.toString());
            matchingEngine = matchingEngineLoader.getPreperedMatchingEngine();
            if (matchingEngine == null) {
                throw new RuntimeException("no prepared matching engine");
            }
            // Nếu snapshot có offset khởi động thì seek Kafka tới offset+1
            if (matchingEngine.getStartupCommandOffset() != null) {
                logger.info("seek to offset: {}", matchingEngine.getStartupCommandOffset() + 1);
                consumer.seek(partition, matchingEngine.getStartupCommandOffset() + 1);
            }
        }
    }

    //Đăng ký Kafka consumer để nhận lệnh từ topic command.
    //this truyền chính nó làm ConsumerRebalanceListener.
    @Override
    protected void doSubscribe() {
        consumer.subscribe(Collections.singletonList(appProperties.getMatchingEngineCommandTopic()), this);
    }

    //Poll Kafka mỗi 5 giây.
    //Mỗi record có:
    //x.value() = Command (ví dụ PlaceOrderCommand, CancelOrderCommand).
    //x.offset() = vị trí trong topic.
    @Override
    protected void doPoll() {
        consumer.poll(Duration.ofSeconds(5))
                .forEach(x -> matchingEngine.executeCommand(x.value(), x.offset()));
    //MatchingEngine sẽ xử lý lệnh trong RAM (hold, unhold, exchange, placeOrder, cancel…).
        // Lưu offset mới nhất để snapshot sau này.
    }
}
