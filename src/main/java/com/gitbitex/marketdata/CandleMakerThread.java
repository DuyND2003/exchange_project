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
 * là một Kafka consumer thread có nhiệm vụ tạo và cập nhật dữ liệu nến (candlestick / OHLCV) cho từng cặp
 * giao dịch (ví dụ: BTC-USDT) theo nhiều khung thời gian (1 phút, 5 phút, 1 giờ, 1 ngày,…).
 * Đọc dữ liệu Trade từ Kafka
 * Tổng hợp Candle
 *Lưu vào database
 * Đảm bảo tính thứ tự
 */
@Slf4j
public class CandleMakerThread extends KafkaConsumerThread<String, Message> implements ConsumerRebalanceListener {
    /**
     * Xác định các khung thời gian tạo nến (tính bằng phút):
     * 1 phút, 5 phút, 15 phút, 30 phút, 60 phút (1h), 360 phút (6h), 1440 phút (1 ngày).
     * → Mỗi Trade sẽ được áp vào 7 loại nến khác nhau.
     */
    private static final int[] GRANULARITY_ARR = new int[]{1, 5, 15, 30, 60, 360, 1440};
    private final CandleRepository candleRepository;
    private final AppProperties appProperties;

    public CandleMakerThread(KafkaConsumer<String, Message> consumer, CandleRepository candleRepository,
                             AppProperties appProperties) {
        super(consumer, logger); // super(consumer, logger) gọi constructor của lớp cha KafkaConsumerThread.
        this.candleRepository = candleRepository;
        this.appProperties = appProperties;
    }

    /**
     * Chỉ log lại khi Kafka thu hồi / gán partition.
     * Không xử lý phức tạp, vì đây là thread chỉ đọc dữ liệu và không giữ state nội bộ lâu dài.
     * @param partitions
     */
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

    /**
     * Đăng ký subscribe topic chứa tất cả Message mà Matching Engine gửi ra:
     */
    @Override
    protected void doSubscribe() {
        consumer.subscribe(Collections.singletonList(appProperties.getMatchingEngineMessageTopic()), this);
    }

    /**
     * Gọi poll() để lấy batch record từ Kafka trong 5 giây.
     * Nếu không có message → return (tránh xử lý rỗng).
     */
    @Override
    @SneakyThrows
    protected void doPoll() {
        var records = consumer.poll(Duration.ofSeconds(5));
        if (records.isEmpty()) {
            return;
        }
        /**
         * Dùng LinkedHashMap để gom tạm candle theo key (candleId).
         * Mục tiêu: gom nhiều trade vào cùng một batch để saveAll() 1 lần (hiệu năng cao hơn).
         */
        LinkedHashMap<String, Candle> candles = new LinkedHashMap<>();
        records.forEach(x -> {
            /**
             * Mỗi record chứa một Message.
             * Nếu là TradeMessage → lấy ra đối tượng Trade.
             */
            Message message = x.value();
            if (message instanceof TradeMessage) {
                Trade trade = ((TradeMessage) message).getTrade();
                /**
                 * Lặp qua tất cả khung thời gian
                 * Làm tròn thời gian (round) về mốc gần nhất theo granularity.
                 * VD: trade lúc 10:02 → nến 1 phút = 10:02,
                 * nến 5 phút = 10:00
                 * nến 15 phút = 09:45, ...
                 */
                for (int granularity : GRANULARITY_ARR) {
                    long time = DateUtil.round(ZonedDateTime.ofInstant(trade.getTime().toInstant(), ZoneId.systemDefault()),
                            ChronoField.MINUTE_OF_DAY, granularity).toEpochSecond();

                    /**
                     * Tạo ID duy nhất cho candle Ví dụ: BTC-USDT-1696604400-5
                     * Nếu chưa có trong batch (candles) → thử tìm trong DB (candleRepository.findById()).
                     */
                    String candleId = trade.getProductId() + "-" + time + "-" + granularity;
                    Candle candle = candles.get(candleId);
                    if (candle == null) {
                        candle = candleRepository.findById(candleId);
                    }
                    /**
                     * Nếu nến chưa tồn tại → tạo mới
                     * → Khởi tạo Candle đầu tiên của giai đoạn:
                     * open = close = low = high = giá giao dịch hiện tại.
                     * volume = khối lượng trade đầu tiên.
                     * tradeId = sequence cuối cùng xử lý.
                     */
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
                        /**
                         * Nếu nến đã tồn tại → cập nhật
                         * * và biến `tradeId` dùng để đảm bảo rằng trade được xử lý theo đúng thứ tự sequence.
                         */
                        // Trường hợp này nghĩa là trade hiện tại có sequence nhỏ hơn hoặc bằng tradeId đã lưu
                        // → Tức là trade đã được xử lý hoặc message Kafka bị gửi lặp lại,  Bỏ qua trade này để tránh ghi đè dữ liệu candle cũ.
                        if (candle.getTradeId() >= trade.getSequence()) {
                            //logger.warn("ignore trade: {}",trade.getTradeId());
                            continue;
                            // Nếu trade mới không liền kề với trade trước đó (có khoảng trống trong sequence)
                        } else if (candle.getTradeId() + 1 != trade.getSequence()) {
                            // Điều này cho thấy Kafka message bị đến "không theo thứ tự" (out of order)
                            // hoặc bị mất trade ở giữa.
                            // Hệ thống yêu cầu trade sequence phải tăng đúng 1 đơn vị mỗi lần
                            // để đảm bảo tính toàn vẹn dữ liệu (không bỏ sót hoặc trùng lặp).
                            throw new RuntimeException(
                                    "out of order sequence: " + " " + (candle.getTradeId()) + " " + trade.getSequence());
                        }
                        /**
                         * Nếu qua được 2 điều kiện trên → trade này là "mới và đúng thứ tự"
                         * ⇒ tiến hành cập nhật dữ liệu Candle.
                         */
                        //  Cập nhật giá đóng cửa (close) của nến = giá trade mới nhất
                        candle.setClose(trade.getPrice());
                        // 2️⃣ Cập nhật giá thấp nhất (low) nếu giá trade mới nhỏ hơn low hiện tại
                        // → dùng BigDecimal.min() để lấy giá trị nhỏ hơn giữa hai giá
                        candle.setLow(candle.getLow().min(trade.getPrice()));
                        // Cập nhật giá cao nhất (high) nếu giá trade mới cao hơn high hiện tại
                        candle.setHigh(candle.getLow().max(trade.getPrice()));
                        //  Cập nhật tổng khối lượng (volume)
                        candle.setVolume(candle.getVolume().add(trade.getSize()));
                        // Cập nhật tradeId cuối cùng đã xử lý (dấu mốc sequence mới nhất)
                        candle.setTradeId(trade.getSequence());
                    }

                    // Gom nến vào batch
                    candles.put(candle.getId(), candle);
                }
            }
        });

        /**
         * 💾 Lưu tất cả candles vào DB
         * Ghi toàn bộ candle cập nhật trong batch vào DB.
         * Ghi log số lượng candle + thời gian xử lý.
         * Cuối cùng commit offset Kafka → đánh dấu batch này đã được xử lý.
         */
        if (!candles.isEmpty()) {
            long t1 = System.currentTimeMillis();
            candleRepository.saveAll(candles.values());
            logger.info("saved {} candle(s) ({}ms)", candles.size(), System.currentTimeMillis() - t1);
        }

        consumer.commitSync();
    }


}
