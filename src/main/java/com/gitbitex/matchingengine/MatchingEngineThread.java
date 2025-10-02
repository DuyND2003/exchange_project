package com.gitbitex.matchingengine;

import com.gitbitex.AppProperties;
import com.gitbitex.matchingengine.command.Command;
import com.gitbitex.matchingengine.snapshot.EngineSnapshotManager;
import com.gitbitex.middleware.kafka.KafkaConsumerThread;
import lombok.Getter;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.springframework.stereotype.Component;

import javax.annotation.Nullable;
import java.time.Duration;
import java.util.Collection;
import java.util.Collections;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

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

    /**
     * MatchingEngineLoader
     *
     * Trách nhiệm:
     * - Định kỳ (mỗi phút) tạo mới một MatchingEngine từ snapshot mới nhất trong DB.
     * - Lưu MatchingEngine này vào biến preperedMatchingEngine để có thể dùng khi cần (ví dụ: switch sang engine mới).
     *
     * Thành phần:
     * - engineSnapshotManager: lấy snapshot state từ MongoDB.
     * - messageSender: để MatchingEngine mới có thể phát message.
     * - preperedMatchingEngine: instance MatchingEngine đã khởi tạo sẵn (volatile để thread-safe).
     *
     * Cơ chế:
     * - startRefreshPreparingMatchingEnginePeriodically():
     *   + Dùng ScheduledThreadPool chạy mỗi 1 phút.
     *   + Tạo MatchingEngine mới từ snapshot.
     *   + Nếu lỗi → log error, không crash toàn bộ tiến trình.
     *
     * => Đây là "background loader" giúp luôn có sẵn một MatchingEngine được phục hồi từ snapshot,
     *    để hệ thống có thể khởi động nhanh hoặc failover khi cần.
     */

    @Slf4j
    @Component
    public static class MatchingEngineLoader {
        private final EngineSnapshotManager engineSnapshotManager;
        private final MessageSender messageSender;
        @Getter
        @Nullable
        private volatile MatchingEngine preperedMatchingEngine;

        public MatchingEngineLoader(EngineSnapshotManager engineSnapshotManager, MessageSender messageSender) {
            this.engineSnapshotManager = engineSnapshotManager;
            this.messageSender = messageSender;
            startRefreshPreparingMatchingEnginePeriodically();
        }

        private void startRefreshPreparingMatchingEnginePeriodically() {
            Executors.newScheduledThreadPool(1).scheduleWithFixedDelay(() -> {
                try {
                    logger.info("reloading latest snapshot");
                    preperedMatchingEngine = new MatchingEngine(engineSnapshotManager, messageSender);
                    logger.info("done");
                } catch (Exception e) {
                    logger.error("matching engine create error: {}", e.getMessage(), e);
                }
            }, 0, 1, TimeUnit.MINUTES);
        }
    }
}
