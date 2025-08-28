package com.gitbitex.middleware.kafka;

import lombok.RequiredArgsConstructor;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.errors.WakeupException;
import org.slf4j.Logger;

import java.util.concurrent.atomic.AtomicBoolean;

/**
 * https://kafka.apache.org/23/javadoc/index.html?org/apache/kafka/clients/consumer/KafkaConsumer.html
 * <p>
 * Multi-threaded Processing
 * The Kafka consumer is NOT thread-safe. All network I/O happens in the thread of the application making the call.
 * It is the responsibility of the user to ensure that multi-threaded access is properly synchronized.
 * Un-synchronized access will result in ConcurrentModificationException.
 * The only exception to this rule is wakeup(), which can safely be used from an external thread to interrupt an
 * active operation. In this case, a WakeupException will be thrown from the thread blocking on the operation. This
 * can be used to shutdown the consumer from another thread. The following snippet shows the typical pattern:
 *
 * @param <K>
 * @param <V>
 */
// KafkaConsumerThread
// - Class abstract mô phỏng một thread consumer Kafka.
// - Vai trò: cung cấp khung chung để subscribe topic, poll message và xử lý trong vòng lặp.
// - Luồng chính:
//   + run(): gọi doSubscribe() để đăng ký topic, sau đó loop doPoll() đến khi shutdown.
//   + shutdown(): set cờ closed và wakeup() consumer để thoát vòng lặp.
//   + interrupt(): gọi shutdown() trước khi dừng thread.
//   + doSubscribe() và doPoll() được subclass override để triển khai chi tiết.
@RequiredArgsConstructor
public abstract class KafkaConsumerThread<K, V> extends Thread {
    protected final KafkaConsumer<K, V> consumer; // KafkaConsumer gốc
    private final AtomicBoolean closed = new AtomicBoolean(); // cờ báo hiệu shutdown
    private final Logger logger;

    // Entry point khi start thread: subscribe rồi poll messages liên tục
    @Override
    public void run() {
        logger.info("starting...");
        try {
            // đăng ký topic (chi tiết để subclass tự cài đặt)
            doSubscribe();

            // loop poll + process cho đến khi closed = true
            while (!closed.get()) {
                doPoll();
            }
        } catch (WakeupException e) {
            // WakeupException được ném ra khi gọi consumer.wakeup()
            // Nếu không phải đang shutdown thì ném lại để không nuốt mất lỗi
            if (!closed.get()) {
                throw e;
            }
        } catch (Exception e) {
            // Bắt mọi exception khác và log
            logger.error("consumer error: {}", e.getMessage(), e);
        } finally {
            // luôn luôn close consumer khi thoát khỏi run()
            consumer.close();
        }
        logger.info("exiting...");
    }

    // shutdown thread: set cờ closed = true và gọi consumer.wakeup() để ngắt poll
    public void shutdown() {
        closed.set(true);
        consumer.wakeup();
    }

    // interrupt thread: gọi shutdown() rồi mới interrupt() thread cha
    @Override
    public void interrupt() {
        this.shutdown();
        super.interrupt();
    }

    // abstract: subclass tự cài đặt logic subscribe topic(s)
    protected abstract void doSubscribe();

    // abstract: subclass tự cài đặt logic poll message và xử lý
    protected abstract void doPoll();
}

