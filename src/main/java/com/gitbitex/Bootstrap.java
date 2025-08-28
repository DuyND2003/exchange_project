package com.gitbitex;

import com.gitbitex.marketdata.*;
import com.gitbitex.marketdata.manager.AccountManager;
import com.gitbitex.marketdata.manager.OrderManager;
import com.gitbitex.marketdata.manager.TickerManager;
import com.gitbitex.marketdata.manager.TradeManager;
import com.gitbitex.marketdata.orderbook.OrderBookSnapshotManager;
import com.gitbitex.marketdata.repository.CandleRepository;
import com.gitbitex.matchingengine.MatchingEngineLoader;
import com.gitbitex.matchingengine.MatchingEngineThread;
import com.gitbitex.matchingengine.MessageSender;
import com.gitbitex.matchingengine.command.Command;
import com.gitbitex.matchingengine.command.CommandDeserializer;
import com.gitbitex.matchingengine.message.MatchingEngineMessageDeserializer;
import com.gitbitex.matchingengine.message.Message;
import com.gitbitex.matchingengine.snapshot.EngineSnapshotManager;
import com.gitbitex.matchingengine.snapshot.MatchingEngineSnapshotThread;
import com.gitbitex.middleware.kafka.KafkaProperties;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.redisson.api.RedissonClient;
import org.springframework.stereotype.Component;

import javax.annotation.PostConstruct;
import java.util.Properties;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;

/**
 * Bootstrap là bean khởi động (startup component) cho hệ thống trading.
 *
 * Nhiệm vụ chính:
 * - Khi ứng dụng Spring Boot khởi động, method init() (được đánh dấu @PostConstruct)
 *   sẽ khởi tạo và start toàn bộ các thread worker nền cần thiết.
 * - Các thread này đọc message từ Kafka (theo groupId riêng) và thực hiện các chức năng:
 *   + MatchingEngineThread: xử lý lệnh khớp (matching engine).
 *   + OrderPersistenceThread: lưu trữ trạng thái order.
 *   + TradePersistenceThread: lưu trữ giao dịch đã khớp.
 *   + AccountPersistenceThread: cập nhật số dư tài khoản.
 *   + CandleMakerThread: tổng hợp dữ liệu trade thành candle OHLCV.
 *   + TickerThread: cập nhật ticker (giá/khối lượng 24h).
 *   + MatchingEngineSnapshotThread, OrderBookSnapshotThread: quản lý snapshot engine và order book.
 *
 * Đặc điểm:
 * - Mỗi thread được đặt tên theo groupId + threadId để dễ debug/log.
 * - Có cơ chế tự phục hồi: nếu một thread ném exception không bắt được,
 *   sẽ được UncaughtExceptionHandler bắt lại và khởi động lại thread sau 3 giây.
 * - Sử dụng KafkaConsumer với cấu hình chung (bootstrap servers, groupId, offset reset...).
 * - Dùng RedissonClient, các Manager và Repository để xử lý logic nghiệp vụ và lưu/persist dữ liệu.
 *
 * => Đây là "trái tim khởi động" của hệ thống, đảm bảo toàn bộ pipeline xử lý trading
 *    (từ Kafka → Engine → DB/Redis) luôn được duy trì và tự phục hồi khi có sự cố.
 */
@Component
@RequiredArgsConstructor
@Slf4j
public class Bootstrap {
    // Các dependency chính được inject vào constructor nhờ @RequiredArgsConstructor
    private final OrderManager orderManager;
    private final AccountManager accountManager;
    private final TradeManager tradeManager;
    private final CandleRepository candleRepository;
    private final TickerManager tickerManager;
    private final AppProperties appProperties;
    private final KafkaProperties kafkaProperties;
    private final EngineSnapshotManager engineSnapshotManager;
    private final MatchingEngineLoader matchingEngineLoader;
    private final MessageSender messageSender;
    private final OrderBookSnapshotManager orderBookSnapshotManager;
    private final RedissonClient redissonClient;

    // ThreadPool để schedule việc restart thread khi thread bị crash (dùng trong UncaughtExceptionHandler)
    private final ScheduledExecutorService executor = Executors.newScheduledThreadPool(8);

    @PostConstruct
    public void init() {
        // Khởi động tất cả các nhóm thread worker khi ứng dụng vừa start
        startMatchingEngine(1);
        startOrderPersistenceThread(1);
        startTradePersistenceThread(1);
        startAccountPersistenceThread(1);
        startCandleMaker(1);
        startTickerThread(1);
        startSnapshotThread(1);
        startOrderBookSnapshotThread(1);
    }

    private void startMatchingEngine(int nThreads) {
        for (int i = 0; i < nThreads; i++) {
            String groupId = "MatchingEngine";
            // Kafka consumer đọc command gửi tới Matching Engine
            var consumer = getEngineCommandKafkaConsumer(groupId);
            // Thread thực hiện logic khớp lệnh
            var thread = new MatchingEngineThread(consumer, matchingEngineLoader, appProperties);
            // Đặt tên thread = "MatchingEngine-<id>" cho dễ debug
            thread.setName(groupId + "-" + thread.getId());
            // Nếu thread này crash, handler sẽ log lỗi và tự động khởi động lại thread mới sau 3s
            thread.setUncaughtExceptionHandler(getUncaughtExceptionHandler(() -> startMatchingEngine(1)));
            thread.start();
        }
    }

    private void startSnapshotThread(int nThreads) {
        for (int i = 0; i < nThreads; i++) {
            String groupId = "EngineSnapshot";
            // Kafka consumer đọc các message snapshot từ Matching Engine (trạng thái toàn cục của engine)
            var consumer = getEngineMessageKafkaConsumer(groupId);
            // Thread chuyên xử lý snapshot của Matching Engine (ghi/truyền trạng thái engine ra ngoài)
            var thread = new MatchingEngineSnapshotThread(consumer, engineSnapshotManager, appProperties);
            thread.setName(groupId + "-" + thread.getId());
            thread.setUncaughtExceptionHandler(getUncaughtExceptionHandler(() -> startSnapshotThread(1)));
            thread.start();
        }
    }

    private void startOrderBookSnapshotThread(int nThreads) {
        for (int i = 0; i < nThreads; i++) {
            String groupId = "OrderBookSnapshot";
            var consumer = getEngineMessageKafkaConsumer(groupId);
            var thread = new OrderBookSnapshotThread(consumer, orderBookSnapshotManager, engineSnapshotManager,
                    appProperties);
            thread.setName(groupId + "-" + thread.getId());
            thread.setUncaughtExceptionHandler(getUncaughtExceptionHandler(() -> startOrderBookSnapshotThread(1)));
            thread.start();
        }
    }

    private void startAccountPersistenceThread(int nThreads) {
        for (int i = 0; i < nThreads; i++) {
            String groupId = "Account";
            var consumer = getEngineMessageKafkaConsumer(groupId);
            var thread = new AccountPersistenceThread(consumer, accountManager, redissonClient,
                    appProperties);
            thread.setName(groupId + "-" + thread.getId());
            thread.setUncaughtExceptionHandler(getUncaughtExceptionHandler(() ->
                    startAccountPersistenceThread(1)));
            thread.start();
        }
    }

    private void startTickerThread(int nThreads) {
        for (int i = 0; i < nThreads; i++) {
            String groupId = "Ticker";
            var consumer = getEngineMessageKafkaConsumer(groupId);
            var thread = new TickerThread(consumer, tickerManager, appProperties);
            thread.setName(groupId + "-" + thread.getId());
            thread.setUncaughtExceptionHandler(getUncaughtExceptionHandler(() -> startTickerThread(1)));
            thread.start();
        }
    }

    private void startOrderPersistenceThread(int nThreads) {
        for (int i = 0; i < nThreads; i++) {
            String groupId = "Order";
            var consumer = getEngineMessageKafkaConsumer(groupId);
            var thread = new OrderPersistenceThread(consumer, orderManager, redissonClient, appProperties);
            thread.setName(groupId + "-" + thread.getId());
            thread.setUncaughtExceptionHandler(getUncaughtExceptionHandler(() ->
                    startOrderPersistenceThread(1)));
            thread.start();
        }
    }

    private void startCandleMaker(int nThreads) {
        for (int i = 0; i < nThreads; i++) {
            String groupId = "CandlerMaker";
            var consumer = getEngineMessageKafkaConsumer(groupId);
            var thread = new CandleMakerThread(consumer, candleRepository, appProperties);
            thread.setName(groupId + "-" + thread.getId());
            thread.setUncaughtExceptionHandler(getUncaughtExceptionHandler(() -> startCandleMaker(1)));
            thread.start();
        }
    }

    private void startTradePersistenceThread(int nThreads) {
        for (int i = 0; i < nThreads; i++) {
            String groupId = "Trade1";
            var consumer = getEngineMessageKafkaConsumer(groupId);
            var thread = new TradePersistenceThread(consumer, tradeManager, redissonClient, appProperties);
            thread.setName(groupId + "-" + thread.getId());
            thread.setUncaughtExceptionHandler(getUncaughtExceptionHandler(() ->
                    startTradePersistenceThread(1)));
            thread.start();
        }
    }

    // Tạo một UncaughtExceptionHandler dùng để bắt các exception không được xử lý trong thread
    // runnable: logic khởi động lại thread (ví dụ: startMatchingEngine(1), startSnapshotThread(1), ... )
    private Thread.UncaughtExceptionHandler getUncaughtExceptionHandler(Runnable runnable) {
        return (t, ex) -> { // lambda: sẽ chạy khi thread t bị crash bởi ex
            // Log lỗi chi tiết: thread nào, exception gì
            logger.error(
                    "Thread {} triggered an uncaught exception and will start a new thread in 3 seconds, ex:{}",
                    t.getName(), ex.getMessage(), ex
            );

            // Dùng ScheduledExecutorService (executor) để hẹn lịch khởi động lại thread mới sau 3 giây
            executor.schedule(() -> {
                try {
                    runnable.run(); // gọi lại logic start thread mới
                } catch (Exception e) {
                    // Nếu khởi động lại thread thất bại thì log lỗi
                    logger.error("start thread failed", e);
                }
            }, 3, java.util.concurrent.TimeUnit.SECONDS);
        };
    }

    // Tạo KafkaConsumer để đọc message loại "Message" (engine events)
    // - groupId: định danh consumer group trong Kafka (vd: EngineSnapshot, Ticker...)
    // - Key deserializer: StringDeserializer (key là string)
    // - Value deserializer: MatchingEngineMessageDeserializer (custom để giải mã message của engine)
    private KafkaConsumer<String, Message> getEngineMessageKafkaConsumer(String groupId) {
        return new KafkaConsumer<>(getProperties(groupId), new StringDeserializer(), new MatchingEngineMessageDeserializer());
    }

    private KafkaConsumer<String, Command> getEngineCommandKafkaConsumer(String groupId) {
        return new KafkaConsumer<>(getProperties(groupId), new StringDeserializer(), new CommandDeserializer());
    }

    private Properties getProperties(String groupId) {
        Properties properties = new Properties();
        properties.put("bootstrap.servers", kafkaProperties.getBootstrapServers());
        properties.put("group.id", groupId);
        properties.put("enable.auto.commit", "false");
        properties.put("session.timeout.ms", "30000");
        properties.put("auto.offset.reset", "earliest");
        properties.put("max.poll.records", 2000);
        return properties;
    }
}
