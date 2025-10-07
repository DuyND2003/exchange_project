package com.gitbitex.marketdata;

import com.alibaba.fastjson.JSON;
import com.gitbitex.AppProperties;
import com.gitbitex.marketdata.entity.OrderEntity;
import com.gitbitex.marketdata.manager.OrderManager;
import com.gitbitex.matchingengine.Order;
import com.gitbitex.matchingengine.message.Message;
import com.gitbitex.matchingengine.message.OrderMessage;
import com.gitbitex.middleware.kafka.KafkaConsumerThread;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.redisson.api.RTopic;
import org.redisson.api.RedissonClient;
import org.redisson.client.codec.StringCodec;

import java.time.Duration;
import java.util.*;

/**
 * thread chịu trách nhiệm lưu trữ dữ liệu lệnh (order) từ Kafka vào database, đồng thời phát (publish)
 * thông tin lệnh đó ra Redis topic "order" để các dịch vụ khác
 */
@Slf4j
public class OrderPersistenceThread extends KafkaConsumerThread<String, Message> implements ConsumerRebalanceListener {
    private final AppProperties appProperties;
    private final OrderManager orderManager;
    private final RTopic orderTopic;  // Redis pub/sub topic "order" để broadcast realtime

    public OrderPersistenceThread(KafkaConsumer<String, Message> kafkaConsumer, OrderManager orderManager,
                                  RedissonClient redissonClient,
                                  AppProperties appProperties) {
        super(kafkaConsumer, logger); // gọi constructor cha (KafkaConsumerThread)
        this.appProperties = appProperties;
        this.orderManager = orderManager;
        // Khởi tạo Redis topic tên "order" với StringCodec để publish JSON string
        this.orderTopic = redissonClient.getTopic("order", StringCodec.INSTANCE);
    }

    // Kafka Rebalance Callback (hiện chưa dùng)
    @Override
    public void onPartitionsRevoked(Collection<TopicPartition> collection) {

    }

    @Override
    public void onPartitionsAssigned(Collection<TopicPartition> collection) {

    }

    @Override
    protected void doSubscribe() {
        // Đăng ký lắng nghe topic của Matching Engine (ví dụ: "matching_engine_message_topic")
        consumer.subscribe(Collections.singletonList(appProperties.getMatchingEngineMessageTopic()), this);
    }

    @Override
    protected void doPoll() {
        // Đọc batch message từ Kafka (timeout 5 giây)
        var records = consumer.poll(Duration.ofSeconds(5));
        // Dùng map tạm để gom các order lại trước khi lưu DB (batch save)
        Map<String, OrderEntity> orders = new HashMap<>();

        records.forEach(x -> {
            Message message = x.value(); // lấy phần value (Message gốc) từ Kafka record
            // Chỉ xử lý nếu là OrderMessage
            if (message instanceof OrderMessage orderMessage) {
                OrderEntity orderEntity = orderEntity(orderMessage);
                orders.put(orderEntity.getId(), orderEntity);  // 2️⃣ Gom vào map (nếu có nhiều order trùng ID thì overwrite)
                // 3️⃣ Phát bản sao message ra Redis topic "order" dạng JSON
                orderTopic.publishAsync(JSON.toJSONString(orderMessage));
            }
        });
        // Sau khi gom xong tất cả OrderEntity → lưu batch 1 lần để tối ưu
        orderManager.saveAll(orders.values());
        // Commit offset Kafka không đồng bộ (async) → đánh dấu batch này đã xử lý
        consumer.commitAsync();
    }

    private OrderEntity orderEntity(OrderMessage message) {
        Order order = message.getOrder();
        OrderEntity orderEntity = new OrderEntity();
        orderEntity.setId(order.getId());
        orderEntity.setSequence(order.getSequence());
        orderEntity.setProductId(order.getProductId());
        orderEntity.setUserId(order.getUserId());
        orderEntity.setStatus(order.getStatus());
        orderEntity.setPrice(order.getPrice());
        orderEntity.setSize(order.getSize());
        orderEntity.setFunds(order.getFunds());
        orderEntity.setClientOid(order.getClientOid());
        orderEntity.setSide(order.getSide());
        orderEntity.setType(order.getType());
        orderEntity.setTime(order.getTime());
        orderEntity.setCreatedAt(new Date());

        // Tính toán phần đã khớp lệnh (filledSize) và tổng giá trị đã khớp (executedValue)
        orderEntity.setFilledSize(order.getSize().subtract(order.getRemainingSize()));
        orderEntity.setExecutedValue(order.getFunds().subtract(order.getRemainingFunds()));
        return orderEntity;
    }
}
