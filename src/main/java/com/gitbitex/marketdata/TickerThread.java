package com.gitbitex.marketdata;

import com.gitbitex.AppProperties;
import com.gitbitex.marketdata.entity.Ticker;
import com.gitbitex.marketdata.manager.TickerManager;
import com.gitbitex.marketdata.util.DateUtil;
import com.gitbitex.matchingengine.Trade;
import com.gitbitex.matchingengine.message.Message;
import com.gitbitex.matchingengine.message.TradeMessage;
import com.gitbitex.middleware.kafka.KafkaConsumerThread;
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
import java.util.HashMap;
import java.util.Map;

/**
 * Một thread rất quan trọng trong hệ thống exchange, chịu trách nhiệm cập nhật dữ liệu giá và
 * volume 24h/30d cho từng cặp sản phẩm (ticker).
 */
@Slf4j
public class TickerThread extends KafkaConsumerThread<String, Message> implements ConsumerRebalanceListener {
    private final AppProperties appProperties;
    private final TickerManager tickerManager;
    // cache tạm ticker theo productId (ví dụ BTC-USDT)
    private final Map<String, Ticker> tickerByProductId = new HashMap<>();

    /**
     * Khi khởi tạo, thread được truyền:
     * KafkaConsumer để đọc message.
     * TickerManager để lưu DB.
     * AppProperties để biết topic Kafka nào cần subscribe.
     */
    public TickerThread(KafkaConsumer<String, Message> consumer, TickerManager tickerManager,
                        AppProperties appProperties) {
        super(consumer, logger);
        this.tickerManager = tickerManager;
        this.appProperties = appProperties;
    }
    // Kafka rebalance log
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
    // Đăng ký Kafka topic
    @Override
    protected void doSubscribe() {
        consumer.subscribe(Collections.singletonList(appProperties.getMatchingEngineMessageTopic()), this);
    }

    /**
     * Luồng xử lý:
     *
     * poll() đọc batch message từ Kafka mỗi 5s.
     * lọc TradeMessage – mỗi giao dịch mới (trade) sẽ cập nhật ticker.
     * Gọi refreshTicker() để tính toán lại dữ liệu giá & khối lượng 24h / 30d.
     * commitSync() đảm bảo Kafka biết batch này đã xử lý.
     */
    @Override
    protected void doPoll() {
        var records = consumer.poll(Duration.ofSeconds(5));
        if (records.isEmpty()) {
            return;
        }

        records.forEach(x -> {
            Message message = x.value();
            if (message instanceof TradeMessage) {
                refreshTicker(((TradeMessage) message).getTrade());
            }
        });

        consumer.commitSync();
    }

    public void refreshTicker(Trade trade) {
        // Lấy ticker cũ trong cache (RAM)
        Ticker ticker = tickerByProductId.get(trade.getProductId());
        if (ticker == null) {
            // Nếu cache trống, đọc ticker cũ từ DB (qua TickerManager)
            ticker = tickerManager.getTicker(trade.getProductId());
        }

        // Nếu đã có ticker → kiểm tra tính liên tục của tradeId
        if (ticker != null) {
            long diff = trade.getSequence() - ticker.getTradeId();
            if (diff <= 0) {
                // trade đã xử lý rồi hoặc bị trùng → bỏ qua
                return;
            } else if (diff > 1) {
                // tradeId nhảy cách → có thể mất message Kafka → dừng để kiểm tra
                throw new RuntimeException("tradeId is discontinuous");
            }
        }

        // Nếu chưa có ticker (tức là trade đầu tiên cho product này)
        if (ticker == null) {
            ticker = new Ticker();
            ticker.setProductId(trade.getProductId());
        }

        /**
         * Xác định khung thời gian 24h & 30d
         * Làm tròn thời gian về mốc đầu ngày (đối với 24h) hoặc đầu tháng (30d).
         * Dùng để xác định xem trade hiện tại có thuộc nến 24h / 30d hiện tại hay phải mở kỳ mới.
         */
        long time24h = DateUtil.round(ZonedDateTime.ofInstant(trade.getTime().toInstant(), ZoneId.systemDefault()),
                ChronoField.MINUTE_OF_DAY, 24 * 60).toEpochSecond();
        long time30d = DateUtil.round(ZonedDateTime.ofInstant(trade.getTime().toInstant(), ZoneId.systemDefault()),
                ChronoField.MINUTE_OF_DAY, 24 * 60 * 30).toEpochSecond();

        //  Cập nhật dữ liệu 24h
        if (ticker.getTime24h() == null || ticker.getTime24h() != time24h) {
            // Nếu là ngày mới → reset dữ liệu 24h
            ticker.setTime24h(time24h);
            ticker.setOpen24h(trade.getPrice());
            ticker.setClose24h(trade.getPrice());
            ticker.setHigh24h(trade.getPrice());
            ticker.setLow24h(trade.getPrice());
            ticker.setVolume24h(trade.getSize());
        } else {
            // Nếu vẫn trong cùng 24h → cập nhật giá & volume
            ticker.setClose24h(trade.getPrice());
            ticker.setHigh24h(ticker.getHigh24h().max(trade.getPrice()));
            ticker.setVolume24h(ticker.getVolume24h().add(trade.getSize()));
        }
        // Cập nhật dữ liệu 30 ngày
        if (ticker.getTime30d() == null || ticker.getTime30d() != time30d) {
            // Nếu sang tháng mới → reset lại thống kê 30 ngày
            ticker.setTime30d(time30d);
            ticker.setOpen30d(trade.getPrice());
            ticker.setClose30d(trade.getPrice());
            ticker.setHigh30d(trade.getPrice());
            ticker.setLow30d(trade.getPrice());
            ticker.setVolume30d(trade.getSize());
        } else {
            // Nếu vẫn trong cùng chu kỳ 30 ngày
            ticker.setClose30d(trade.getPrice());
            ticker.setHigh30d(ticker.getHigh30d().max(trade.getPrice()));
            ticker.setVolume30d(ticker.getVolume30d().add(trade.getSize()));
        }
        ticker.setLastSize(trade.getSize());    // khối lượng giao dịch cuối cùng
        ticker.setTime(trade.getTime());
        ticker.setPrice(trade.getPrice());
        ticker.setSide(trade.getSide());
        ticker.setTradeId(trade.getSequence());
        // Lưu lại vào cache
        tickerByProductId.put(trade.getProductId(), ticker);
        // Lưu xuống DB qua TickerManager
        tickerManager.saveTicker(ticker);
    }

}
