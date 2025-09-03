package com.gitbitex.middleware.kafka;

import lombok.RequiredArgsConstructor;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.errors.WakeupException;
import org.slf4j.Logger;

import java.util.concurrent.atomic.AtomicBoolean;

/**
 * KafkaConsumerThread<K, V>
 *
 * Layer: Middleware (Kafka Integration)
 *
 * Nhiệm vụ chính:
 * - Đóng vai trò là lớp cơ sở (abstract base class) cho mọi Kafka consumer thread trong hệ thống.
 * - Quản lý vòng đời KafkaConsumer theo mẫu chuẩn: subscribe → poll → xử lý message → shutdown.
 * - Đảm bảo việc shutdown an toàn bằng cách dùng `WakeupException` và cờ `closed`.
 *
 * Luồng xử lý:
 * - run():
 *   + Gọi `doSubscribe()` (được subclass override) để đăng ký topic.
 *   + Lặp liên tục `doPoll()` (được subclass override) để lấy và xử lý message.
 *   + Khi `shutdown()` được gọi, set `closed = true` và gọi `consumer.wakeup()` để ngắt poll.
 *   + Luôn `close()` consumer khi thoát để giải phóng tài nguyên.
 * - shutdown(): set cờ đóng và gọi `wakeup()` để thoát poll.
 * - interrupt(): đảm bảo gọi shutdown trước khi ngắt thread.
 *
 * Thành phần sử dụng:
 * - Được kế thừa bởi nhiều thread chuyên trách:
 *   + MatchingEngineThread: xử lý command.
 *   + MatchingEngineSnapshotThread: lưu snapshot engine.
 *   + OrderPersistenceThread / TradePersistenceThread / AccountPersistenceThread: đồng bộ dữ liệu xuống DB.
 *   + CandleMakerThread, TickerThread: tính toán dữ liệu thị trường.
 *
 * => Đây là "framework" chung cho toàn bộ Kafka consumer trong dự án, giúp tránh lặp lại code vòng lặp poll/shutdown
 *    và chuẩn hóa cách xử lý luồng Kafka thread-safe.
 */

@RequiredArgsConstructor
public abstract class KafkaConsumerThread<K, V> extends Thread {
    protected final KafkaConsumer<K, V> consumer;
    private final AtomicBoolean closed = new AtomicBoolean();
    private final Logger logger;

    @Override
    public void run() {
        logger.info("starting...");
        try {
            doSubscribe();
            while (!closed.get()) {
                doPoll();
            }
        } catch (WakeupException e) {
            if (!closed.get()) {
                throw e;
            }
        } catch (Exception e) {
            logger.error("consumer error: {}", e.getMessage(), e);
        } finally {
            consumer.close();
        }
        logger.info("exiting...");
    }

    public void shutdown() {
        closed.set(true);
        consumer.wakeup();
    }

    @Override
    public void interrupt() {
        this.shutdown();
        super.interrupt();
    }

    protected abstract void doSubscribe();

    protected abstract void doPoll();
}
