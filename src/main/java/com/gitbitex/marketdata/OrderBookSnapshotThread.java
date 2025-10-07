package com.gitbitex.marketdata;

import com.gitbitex.AppProperties;
import com.gitbitex.enums.OrderStatus;
import com.gitbitex.marketdata.orderbook.L2OrderBook;
import com.gitbitex.marketdata.orderbook.OrderBook;
import com.gitbitex.marketdata.orderbook.OrderBookSnapshotManager;
import com.gitbitex.matchingengine.Order;
import com.gitbitex.matchingengine.Product;
import com.gitbitex.matchingengine.message.Message;
import com.gitbitex.matchingengine.message.OrderMessage;
import com.gitbitex.matchingengine.snapshot.EngineSnapshotManager;
import com.gitbitex.matchingengine.snapshot.EngineState;
import com.gitbitex.middleware.kafka.KafkaConsumerThread;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;

import java.time.Duration;
import java.util.Collection;
import java.util.Collections;
import java.util.concurrent.ConcurrentHashMap;

/**
 *OrderBookSnapshotThread là một worker chạy nền trong hệ thống sàn giao dịch (exchange backend), có nhiệm vụ:
 * Theo dõi luồng lệnh từ Kafka, duy trì sổ lệnh (order book) trong bộ nhớ, và định kỳ tạo bản snapshot (L2) để lưu ra Redis hoặc DB.
 * Các snapshot này được Feed Service sử dụng để gửi realtime order book cho frontend (ứng dụng hiển thị bảng giá mua/bán).
 */
@Slf4j
public class OrderBookSnapshotThread extends KafkaConsumerThread<String, Message> implements ConsumerRebalanceListener {
    // Bộ nhớ tạm chứa toàn bộ OrderBook (mức L3) cho từng cặp sản phẩm (productId).
    private final ConcurrentHashMap<String, OrderBook> orderBooks = new ConcurrentHashMap<>();
    // Bộ nhớ tạm chứa bản snapshot L2 (top N giá mua/bán)
    private final ConcurrentHashMap<String, L2OrderBook> l2OrderBooks = new ConcurrentHashMap<>();
    // Quản lý việc lưu snapshot L2 vào Redis hoặc DB.
    private final OrderBookSnapshotManager orderBookSnapshotManager;
    // Dùng để restore trạng thái order book khi consumer được assign partition mới.
    private final EngineSnapshotManager stateStore;
    private final AppProperties appProperties;

    public OrderBookSnapshotThread(KafkaConsumer<String, Message> consumer,
                                   OrderBookSnapshotManager orderBookSnapshotManager,
                                   EngineSnapshotManager engineSnapshotManager,
                                   AppProperties appProperties) {
        super(consumer, logger);
        this.orderBookSnapshotManager = orderBookSnapshotManager;
        this.stateStore = engineSnapshotManager;
        this.appProperties = appProperties;
    }

    @Override
    public void onPartitionsRevoked(Collection<TopicPartition> collection) {

    }

    /**
     * Khôi phục trạng thái (restore) khi thread khởi động
     * Khi Kafka gán partition (sau restart hoặc rebalance), thread này:
     * Đọc dữ liệu từ EngineSnapshotManager (đã lưu state engine trước đó).
     * Lấy lại toàn bộ order book hiện có trong hệ thống.
     * Di chuyển Kafka consumer đến offset cuối cùng đã xử lý (để tránh đọc lại dữ liệu cũ).
     */
    @Override
    public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
        // Khi consumer được assign partition mới → cần khôi phục lại trạng thái
        stateStore.runInSession(session -> {
            // 1️⃣ Lấy EngineState từ snapshot (bao gồm offset và orders hiện có)
            EngineState engineState = stateStore.getEngineState(session);
            if (engineState != null && engineState.getMessageOffset() != null) {
                // 2️⃣ Di chuyển Kafka consumer đến offset kế tiếp để không đọc lại message cũ
                this.consumer.seek(partitions.iterator().next(), engineState.getMessageOffset() + 1);
            }

            // 3️⃣ Khôi phục từng product và order trong snapshot engine
            for (Product product : this.stateStore.getProducts(session)) {
                orderBooks.remove(product.getId());
                for (Order order : stateStore.getOrders(session, product.getId())) {
                    // Lấy (hoặc tạo mới) orderBook cho từng cặp sản phẩm
                    OrderBook orderBook = getOrderBook(product.getId());
                    // Thêm toàn bộ order đã khớp nhưng chưa hoàn tất vào sổ
                    orderBook.addOrder(order);
                }
            }
        });
    }

    /**
     * Subscribe vào topic chứa toàn bộ message của engine (Message có thể là OrderMessage, TradeMessage, ...).
     */
    @Override
    protected void doSubscribe() {
        consumer.subscribe(Collections.singletonList(appProperties.getMatchingEngineMessageTopic()), this);
    }

    /**
     * Xử lý từng OrderMessage
     * Mỗi 5 giây đọc batch message từ Kafka.
     * Thread này duy trì “phiên bản realtime” của order book cho mỗi productId.
     * Sequence giúp biết thứ tự message → dùng để phát hiện khi nào snapshot cũ lỗi thời.
     * Định kỳ tạo snapshot L2
     */
    @Override
    protected void doPoll() {
        var records = consumer.poll(Duration.ofSeconds(5));
        records.forEach(x -> {
            Message message = x.value();
            if (message instanceof OrderMessage orderMessage) {
                Order order = orderMessage.getOrder();
                OrderBook orderBook = getOrderBook(order.getProductId());

                // Nếu trạng thái order còn mở (OPEN) → thêm vào sổ lệnh
                if (order.getStatus() == OrderStatus.OPEN) {
                    orderBook.addOrder(order);
                    // Nếu order đã khớp hoặc hủy → xóa khỏi sổ lệnh
                } else {
                    orderBook.removeOrder(order);
                }
                // Ghi nhận sequence hiện tại của orderBook (quan trọng để so sánh snapshot)
                orderBook.setSequence(orderMessage.getOrderBookSequence());
            }
        });

        /**
         * Quyết định khi nào cần snapshot lại
         * Ba điều kiện để snapshot mới:
         * Chưa có snapshot L2 → cần tạo đầu tiên.
         * OrderBook thay đổi >1000 lần → snapshot cũ quá lỗi thời.
         * Đã hơn 1 giây kể từ snapshot trước → cần snapshot định kỳ để phục vụ realtime.
         */
        orderBooks.entrySet().parallelStream().forEach(e -> {

            String productId=e.getKey();
            OrderBook orderBook= e.getValue();
            L2OrderBook l2OrderBook = l2OrderBooks.get(productId);

            // Điều kiện tạo snapshot mới:
            if (l2OrderBook == null ||
                    orderBook.getSequence() - l2OrderBook.getSequence() > 1000 ||
                    System.currentTimeMillis() - l2OrderBook.getTime() > 1000) {
                takeL2OrderBookSnapshot(orderBook);
            }
        });
    }

    // Hàm lấy (hoặc tạo mới) order book
    private OrderBook getOrderBook(String productId) {
        OrderBook orderBook = orderBooks.get(productId);
        if (orderBook == null) {
            orderBook = new OrderBook(productId);
            orderBooks.put(productId, orderBook);
        }
        return orderBook;
    }

    /**
     * Hàm tạo snapshot L2
     * Chỉ giữ 25 mức giá cao nhất (bid) và thấp nhất (ask).
     * Giúp client load nhanh hơn, giảm dung lượng truyền dữ liệu WebSocket.
     * Gọi saveL2BatchOrderBook() → lưu snapshot vào Redis (thường là key: l2:{productId}).
     */
    private void takeL2OrderBookSnapshot(OrderBook orderBook) {
        logger.info("taking level2 order book snapshot: sequence={}", orderBook.getSequence());
        L2OrderBook l2OrderBook = new L2OrderBook(orderBook, 25);
        l2OrderBooks.put(orderBook.getProductId(), l2OrderBook);
        orderBookSnapshotManager.saveL2BatchOrderBook(l2OrderBook);
    }

}
