package com.gitbitex.marketdata;

import com.alibaba.fastjson.JSON;
import com.gitbitex.AppProperties;
import com.gitbitex.marketdata.entity.TradeEntity;
import com.gitbitex.marketdata.manager.TradeManager;
import com.gitbitex.matchingengine.Trade;
import com.gitbitex.matchingengine.message.Message;
import com.gitbitex.matchingengine.message.TradeMessage;
import com.gitbitex.middleware.kafka.KafkaConsumerThread;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.redisson.api.RTopic;
import org.redisson.api.RedissonClient;
import org.redisson.client.codec.StringCodec;

import java.time.Duration;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

/**
 * TradePersistenceThread
 *
 * Layer: Infrastructure Service (Persistence & Messaging Integration)
 *
 * Nhiệm vụ chính:
 * - Lắng nghe TradeMessage từ Kafka (topic matchingEngineMessageTopic).
 * - Chuyển đổi TradeMessage → TradeEntity để lưu DB.
 * - Publish TradeMessage ra Redis topic "trade" để Feed/WebSocket layer broadcast cho client.
 *
 * Hành vi:
 * - doSubscribe():
 *      + Subscribe Kafka consumer vào topic chứa message từ Matching Engine.
 *
 * - doPoll():
 *      + Poll batch record từ Kafka (timeout 5s).
 *      + Với mỗi TradeMessage:
 *          * Convert thành TradeEntity (tradeEntity()).
 *          * Gom vào map tạm.
 *          * Publish tradeMessage ra Redis topic "trade".
 *      + Sau khi duyệt batch → gọi tradeManager.saveAll() để lưu toàn bộ xuống DB.
 *      + Commit offset async để xác nhận batch đã xử lý thành công.
 *
 * - tradeEntity(tradeMessage):
 *      + Mapping đầy đủ các trường từ Trade → TradeEntity:
 *          * id = productId-sequence (unique key).
 *          * sequence, time, size, price, productId.
 *          * makerOrderId, takerOrderId, side.
 *
 * Thành phần sử dụng:
 * - TradeManager: lưu danh sách TradeEntity xuống MongoDB.
 * - RedissonClient (tradeTopic): publish TradeMessage để WebSocket feed phát cho client subscribe channel "match".
 * - TickerThread / CandleMakerThread: tiêu thụ dữ liệu trade để tính toán ticker và candle.
 * - API Layer (TradeController): trả về lịch sử giao dịch (recent trades) cho trader UI/bot.
 *
 * => Đây là thread persistence chuyên trách cho **Trade**:
 *    + Kafka → DB: đảm bảo lịch sử giao dịch được lưu bền vững.
 *    + Kafka → Redis → WebSocket: đảm bảo client thấy trade real-time (khớp lệnh mới).
 *    Cùng với OrderPersistenceThread và AccountPersistenceThread, nó hoàn thiện pipeline persistence
 *    cho ba loại dữ liệu cốt lõi của sàn: Order – Trade – Account.
 */
@Slf4j
public class TradePersistenceThread extends KafkaConsumerThread<String, Message> implements ConsumerRebalanceListener {
    private final TradeManager tradeManager;
    private final AppProperties appProperties;
    private final RTopic tradeTopic;

    public TradePersistenceThread(KafkaConsumer<String, Message> consumer, TradeManager tradeManager,
                                  RedissonClient redissonClient,
                                  AppProperties appProperties) {
        super(consumer, logger);
        this.tradeManager = tradeManager;
        this.appProperties = appProperties;
        this.tradeTopic = redissonClient.getTopic("trade", StringCodec.INSTANCE);
    }

    @Override
    public void onPartitionsRevoked(Collection<TopicPartition> collection) {

    }

    @Override
    public void onPartitionsAssigned(Collection<TopicPartition> collection) {

    }

    @Override
    protected void doSubscribe() {
        consumer.subscribe(Collections.singletonList(appProperties.getMatchingEngineMessageTopic()), this);
    }

    @Override
    protected void doPoll() {
        var records = consumer.poll(Duration.ofSeconds(5));
        Map<String, TradeEntity> trades = new HashMap<>();
        records.forEach(x -> {
            Message message = x.value();
            if (message instanceof TradeMessage tradeMessage) {
                TradeEntity tradeEntity = tradeEntity(tradeMessage);
                trades.put(tradeEntity.getId(), tradeEntity);
                tradeTopic.publishAsync(JSON.toJSONString(tradeMessage));
            }
        });
        tradeManager.saveAll(trades.values());

        consumer.commitAsync();
    }

    private TradeEntity tradeEntity(TradeMessage message) {
        Trade trade = message.getTrade();
        TradeEntity tradeEntity = new TradeEntity();
        tradeEntity.setId(trade.getProductId() + "-" + trade.getSequence());
        tradeEntity.setSequence(trade.getSequence());
        tradeEntity.setTime(trade.getTime());
        tradeEntity.setSize(trade.getSize());
        tradeEntity.setPrice(trade.getPrice());
        tradeEntity.setProductId(trade.getProductId());
        tradeEntity.setMakerOrderId(trade.getMakerOrderId());
        tradeEntity.setTakerOrderId(trade.getTakerOrderId());
        tradeEntity.setSide(trade.getSide());
        return tradeEntity;
    }
}
