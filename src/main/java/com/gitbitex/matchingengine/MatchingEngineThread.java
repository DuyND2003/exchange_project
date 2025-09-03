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

/**
 * MatchingEngineThread
 *
 * Thread chính của Matching Engine, chạy Kafka consumer để đọc command từ topic và xử lý.
 *
 * Nhiệm vụ:
 * - Subscribe vào Kafka topic chứa command (matchingEngineCommandTopic).
 * - Khi được assign partition:
 *   + Lấy MatchingEngine đã chuẩn bị sẵn từ MatchingEngineLoader.
 *   + Nếu có offset trong snapshot → seek đến offset+1 để tránh xử lý lặp.
 * - doPoll():
 *   + Poll các Command từ Kafka.
 *   + Với mỗi command → gọi matchingEngine.executeCommand(command, offset).
 *
 * Thành phần:
 * - matchingEngineLoader: cung cấp MatchingEngine đã khởi tạo từ snapshot.
 * - matchingEngine: instance đang chạy, xử lý tất cả command.
 * - appProperties: lấy config (topic name).
 *
 * => Đây là "entry point" đưa command từ Kafka vào bộ não MatchingEngine,
 *    giúp hệ thống vận hành real-time, đồng bộ với offset trong snapshot để đảm bảo không mất/lặp lệnh.
 */

@Slf4j
public class MatchingEngineThread extends KafkaConsumerThread<String, Command>
        implements ConsumerRebalanceListener {
    private final AppProperties appProperties;
    private final MatchingEngineLoader matchingEngineLoader;
    private MatchingEngine matchingEngine;

    public MatchingEngineThread(KafkaConsumer<String, Command> consumer, MatchingEngineLoader matchingEngineLoader,
                                AppProperties appProperties) {
        super(consumer, logger);
        this.appProperties = appProperties;
        this.matchingEngineLoader = matchingEngineLoader;

    }

    @Override
    public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
        for (TopicPartition partition : partitions) {
            logger.warn("partition revoked: {}", partition.toString());
        }
    }

    @Override
    public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
        for (TopicPartition partition : partitions) {
            logger.info("partition assigned: {}", partition.toString());
            matchingEngine = matchingEngineLoader.getPreperedMatchingEngine();
            if (matchingEngine == null) {
                throw new RuntimeException("no prepared matching engine");
            }
            if (matchingEngine.getStartupCommandOffset() != null) {
                logger.info("seek to offset: {}", matchingEngine.getStartupCommandOffset() + 1);
                consumer.seek(partition, matchingEngine.getStartupCommandOffset() + 1);
            }
        }
    }

    @Override
    protected void doSubscribe() {
        consumer.subscribe(Collections.singletonList(appProperties.getMatchingEngineCommandTopic()), this);
    }

    @Override
    protected void doPoll() {
        consumer.poll(Duration.ofSeconds(5))
                .forEach(x -> matchingEngine.executeCommand(x.value(), x.offset()));
    }
}
