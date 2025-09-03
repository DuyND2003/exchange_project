package com.gitbitex.marketdata;

import com.gitbitex.AppProperties;
import com.gitbitex.marketdata.entity.Candle;
import com.gitbitex.marketdata.repository.CandleRepository;
import com.gitbitex.marketdata.util.DateUtil;
import com.gitbitex.matchingengine.Trade;
import com.gitbitex.matchingengine.message.Message;
import com.gitbitex.matchingengine.message.TradeMessage;
import com.gitbitex.middleware.kafka.KafkaConsumerThread;
import lombok.SneakyThrows;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;

import java.time.Duration;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.time.temporal.ChronoField;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashMap;

/**
 * CandleMakerThread
 *
 * Layer: Infrastructure Service (Persistence & Market Data Aggregation)
 *
 * Nhiệm vụ chính:
 * - Lắng nghe TradeMessage từ Kafka (topic matchingEngineMessageTopic).
 * - Từ các giao dịch (Trade), tính toán và cập nhật dữ liệu Candle (OHLCV) cho nhiều độ phân giải (granularity).
 * - Lưu candle xuống MongoDB thông qua CandleRepository.
 *
 * Hành vi:
 * - doSubscribe(): Subscribe Kafka consumer vào topic chứa message từ Matching Engine.
 * - doPoll():
 *      + Poll batch record từ Kafka (timeout 5s).
 *      + Với mỗi TradeMessage:
 *          * Sinh Candle cho từng granularity trong GRANULARITY_ARR (1m, 5m, 15m, 30m, 1h, 6h, 1d).
 *          * Làm tròn timestamp về bucket thời gian phù hợp (round theo minute-of-day).
 *          * Nếu chưa có Candle → tạo mới (open=close=low=high=trade.price, volume=trade.size).
 *          * Nếu Candle đã tồn tại → cập nhật close, low, high, volume, tradeId.
 *          * Kiểm tra sequence của trade để đảm bảo dữ liệu không out-of-order.
 *      + Gom Candle vào batch, lưu tất cả xuống DB bằng candleRepository.saveAll().
 *      + Ghi log số lượng candle đã lưu và thời gian thực thi.
 *      + Commit offset để xác nhận batch đã xử lý thành công.
 *
 * - GRANULARITY_ARR: định nghĩa các khoảng thời gian chuẩn để tạo nến (1m → 1 ngày).
 * - accountEntity(): không có ở đây, nhưng logic tương tự như AccountPersistenceThread với Trade → Candle.
 *
 * Thành phần sử dụng:
 * - CandleRepository: thao tác lưu/truy vấn Candle trong MongoDB.
 * - TickerManager / Feed: đọc Candle để cập nhật dữ liệu chart real-time cho client.
 * - Client UI / Bot: hiển thị biểu đồ giá (chart) dựa trên dữ liệu Candle đã được tính toán.
 *
 * => Đây là thành phần cầu nối giữa dữ liệu Trade (từng giao dịch riêng lẻ) và dữ liệu Candle (OHLCV).
 *    Nó giúp biến dữ liệu giao dịch raw thành dữ liệu thị trường dễ hiểu, phục vụ hiển thị biểu đồ và phân tích kỹ thuật.
 */
@Slf4j
public class CandleMakerThread extends KafkaConsumerThread<String, Message> implements ConsumerRebalanceListener {
    private static final int[] GRANULARITY_ARR = new int[]{1, 5, 15, 30, 60, 360, 1440};
    private final CandleRepository candleRepository;
    private final AppProperties appProperties;

    public CandleMakerThread(KafkaConsumer<String, Message> consumer, CandleRepository candleRepository,
                             AppProperties appProperties) {
        super(consumer, logger);
        this.candleRepository = candleRepository;
        this.appProperties = appProperties;
    }

    @Override
    public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
        for (TopicPartition partition : partitions) {
            logger.info("partition revoked: {}", partition.toString());
        }
    }

    @Override
    public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
        for (TopicPartition partition : partitions) {
            logger.info("partition assigned: {}", partition.toString());
        }
    }

    @Override
    protected void doSubscribe() {
        consumer.subscribe(Collections.singletonList(appProperties.getMatchingEngineMessageTopic()), this);
    }

    @Override
    @SneakyThrows
    protected void doPoll() {
        var records = consumer.poll(Duration.ofSeconds(5));
        if (records.isEmpty()) {
            return;
        }

        LinkedHashMap<String, Candle> candles = new LinkedHashMap<>();
        records.forEach(x -> {
            Message message = x.value();
            if (message instanceof TradeMessage) {
                Trade trade = ((TradeMessage) message).getTrade();
                for (int granularity : GRANULARITY_ARR) {
                    long time = DateUtil.round(ZonedDateTime.ofInstant(trade.getTime().toInstant(), ZoneId.systemDefault()),
                            ChronoField.MINUTE_OF_DAY, granularity).toEpochSecond();
                    String candleId = trade.getProductId() + "-" + time + "-" + granularity;
                    Candle candle = candles.get(candleId);
                    if (candle == null) {
                        candle = candleRepository.findById(candleId);
                    }

                    if (candle == null) {
                        candle = new Candle();
                        candle.setId(candleId);
                        candle.setProductId(trade.getProductId());
                        candle.setGranularity(granularity);
                        candle.setTime(time);
                        candle.setProductId(trade.getProductId());
                        candle.setOpen(trade.getPrice());
                        candle.setClose(trade.getPrice());
                        candle.setLow(trade.getPrice());
                        candle.setHigh(trade.getPrice());
                        candle.setVolume(trade.getSize());
                        candle.setTradeId(trade.getSequence());
                    } else {
                        if (candle.getTradeId() >= trade.getSequence()) {
                            //logger.warn("ignore trade: {}",trade.getTradeId());
                            continue;
                        } else if (candle.getTradeId() + 1 != trade.getSequence()) {
                            throw new RuntimeException(
                                    "out of order sequence: " + " " + (candle.getTradeId()) + " " + trade.getSequence());
                        }
                        candle.setClose(trade.getPrice());
                        candle.setLow(candle.getLow().min(trade.getPrice()));
                        candle.setHigh(candle.getLow().max(trade.getPrice()));
                        candle.setVolume(candle.getVolume().add(trade.getSize()));
                        candle.setTradeId(trade.getSequence());
                    }

                    candles.put(candle.getId(), candle);
                }
            }
        });

        if (!candles.isEmpty()) {
            long t1 = System.currentTimeMillis();
            candleRepository.saveAll(candles.values());
            logger.info("saved {} candle(s) ({}ms)", candles.size(), System.currentTimeMillis() - t1);
        }

        consumer.commitSync();
    }


}
