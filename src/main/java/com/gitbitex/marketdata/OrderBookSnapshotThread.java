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
 * OrderBookSnapshotThread
 *
 * Layer: Infrastructure Service (Market Data Snapshot & Persistence)
 *
 * Nhiệm vụ chính:
 * - Lắng nghe OrderMessage từ Kafka để duy trì OrderBook nội bộ (theo productId).
 * - Cập nhật OrderBook khi có order mới (OPEN) hoặc order bị huỷ/khớp (không còn OPEN).
 * - Định kỳ sinh snapshot L2OrderBook (depth 25) và lưu vào Redis qua OrderBookSnapshotManager.
 * - Kết hợp với EngineSnapshotManager để khôi phục trạng thái OrderBook khi rebalance partition.
 *
 * Hành vi:
 * - onPartitionsAssigned():
 *      + Khi consumer được assign partition mới, khôi phục trạng thái từ EngineSnapshotManager.
 *      + Restore message offset và toàn bộ OrderBook (theo từng product).
 *
 * - doSubscribe(): Subscribe vào topic chứa message từ Matching Engine.
 *
 * - doPoll():
 *      + Poll record từ Kafka (timeout 5s).
 *      + Với mỗi OrderMessage:
 *          * Nếu order.status = OPEN → add vào OrderBook.
 *          * Ngược lại → remove khỏi OrderBook.
 *          * Cập nhật sequence của OrderBook.
 *      + Với mỗi OrderBook:
 *          * Nếu chưa có snapshot L2, hoặc chênh lệch sequence > 1000, hoặc snapshot quá 1s → sinh snapshot mới.
 *          * Gọi takeL2OrderBookSnapshot() để lưu snapshot L2 batch vào Redis và update cache.
 *
 * - getOrderBook(productId): Lấy hoặc tạo mới OrderBook trong cache.
 * - takeL2OrderBookSnapshot(orderBook): Tạo snapshot L2 (depth 25), lưu vào Redis, log sequence.
 *
 * Thành phần sử dụng:
 * - OrderBookSnapshotManager: lưu L2 snapshot vào Redis và publish notify.
 * - EngineSnapshotManager: khôi phục trạng thái OrderBook khi consumer rebalance.
 * - Feed layer (WebSocket): lấy snapshot từ Redis để phát cho client subscribe channel "level2".
 *
 * => Đây là cầu nối quan trọng giữa Matching Engine (Kafka output) và WebSocket feed:
 *    + Duy trì OrderBook nội bộ (nguồn dữ liệu chính xác).
 *    + Định kỳ snapshot L2 để phát real-time cho trader client.
 *    + Đảm bảo khả năng khôi phục khi Kafka consumer bị rebalance hoặc restart.
 */

@Slf4j
public class OrderBookSnapshotThread extends KafkaConsumerThread<String, Message> implements ConsumerRebalanceListener {
    private final ConcurrentHashMap<String, OrderBook> orderBooks = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, L2OrderBook> l2OrderBooks = new ConcurrentHashMap<>();
    private final OrderBookSnapshotManager orderBookSnapshotManager;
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

    @Override
    public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
        // restore order book from engine state
        stateStore.runInSession(session -> {
            EngineState engineState = stateStore.getEngineState(session);
            if (engineState != null && engineState.getMessageOffset() != null) {
                this.consumer.seek(partitions.iterator().next(), engineState.getMessageOffset() + 1);
            }

            // restore order books
            for (Product product : this.stateStore.getProducts(session)) {
                orderBooks.remove(product.getId());
                for (Order order : stateStore.getOrders(session, product.getId())) {
                    OrderBook orderBook = getOrderBook(product.getId());
                    orderBook.addOrder(order);
                }
            }
        });
    }

    @Override
    protected void doSubscribe() {
        consumer.subscribe(Collections.singletonList(appProperties.getMatchingEngineMessageTopic()), this);
    }

    @Override
    protected void doPoll() {
        var records = consumer.poll(Duration.ofSeconds(5));
        records.forEach(x -> {
            Message message = x.value();
            if (message instanceof OrderMessage orderMessage) {
                Order order = orderMessage.getOrder();
                OrderBook orderBook = getOrderBook(order.getProductId());
                if (order.getStatus() == OrderStatus.OPEN) {
                    orderBook.addOrder(order);
                } else {
                    orderBook.removeOrder(order);
                }
                orderBook.setSequence(orderMessage.getOrderBookSequence());
            }
        });

        orderBooks.entrySet().parallelStream().forEach(e -> {
            String productId=e.getKey();
            OrderBook orderBook= e.getValue();
            L2OrderBook l2OrderBook = l2OrderBooks.get(productId);
            if (l2OrderBook == null ||
                    orderBook.getSequence() - l2OrderBook.getSequence() > 1000 ||
                    System.currentTimeMillis() - l2OrderBook.getTime() > 1000) {
                takeL2OrderBookSnapshot(orderBook);
            }
        });
    }

    private OrderBook getOrderBook(String productId) {
        OrderBook orderBook = orderBooks.get(productId);
        if (orderBook == null) {
            orderBook = new OrderBook(productId);
            orderBooks.put(productId, orderBook);
        }
        return orderBook;
    }

    private void takeL2OrderBookSnapshot(OrderBook orderBook) {
        logger.info("taking level2 order book snapshot: sequence={}", orderBook.getSequence());
        L2OrderBook l2OrderBook = new L2OrderBook(orderBook, 25);
        l2OrderBooks.put(orderBook.getProductId(), l2OrderBook);
        orderBookSnapshotManager.saveL2BatchOrderBook(l2OrderBook);
    }

}
