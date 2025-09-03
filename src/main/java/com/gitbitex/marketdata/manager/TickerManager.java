package com.gitbitex.marketdata.manager;

import com.alibaba.fastjson.JSON;
import com.gitbitex.marketdata.entity.Ticker;
import org.redisson.api.RTopic;
import org.redisson.api.RedissonClient;
import org.redisson.client.codec.StringCodec;
import org.springframework.stereotype.Component;

/**
 * TickerManager
 *
 * Layer: Domain Service / Market Data Manager
 *
 * Nhiệm vụ chính:
 * - Quản lý dữ liệu ticker (giá giao dịch gần nhất, volume 24h, high/low, …) cho từng sản phẩm (productId).
 * - Lưu trữ ticker vào Redis (dùng RedissonClient).
 * - Phát (publish) sự kiện ticker ra kênh "ticker" trong Redis Pub/Sub để các consumer (ví dụ FeedMessageListener)
 *   có thể lắng nghe và broadcast tới WebSocket clients.
 *
 * Hành vi:
 * - getTicker(productId):
 *      + Truy vấn dữ liệu ticker từ Redis bucket theo key `<productId>.ticker`.
 *      + Parse JSON thành đối tượng Ticker.
 *      + Trả về null nếu chưa có dữ liệu.
 *
 * - saveTicker(ticker):
 *      + Convert đối tượng Ticker sang JSON string.
 *      + Lưu xuống Redis bucket với key `<productId>.ticker`.
 *      + Publish dữ liệu ticker sang topic "ticker" để các service khác nhận được update.
 *
 * - keyForTicker(productId):
 *      + Sinh ra key cho Redis bucket, ví dụ "BTC-USD.ticker".
 *
 * Ý nghĩa:
 * - Đây là cầu nối giữa hệ thống khớp lệnh (Matching Engine) và lớp realtime (WebSocket).
 * - Đảm bảo client có thể subscribe và nhận dữ liệu ticker mới nhất tức thời.
 */

@Component
public class TickerManager {
    private final RedissonClient redissonClient;
    private final RTopic tickerTopic;

    public TickerManager(RedissonClient redissonClient) {
        this.redissonClient = redissonClient;
        this.tickerTopic = redissonClient.getTopic("ticker", StringCodec.INSTANCE);
    }

    public Ticker getTicker(String productId) {
        Object val = redissonClient.getBucket(keyForTicker(productId), StringCodec.INSTANCE).get();
        if (val == null) {
            return null;
        }
        return JSON.parseObject(val.toString(), Ticker.class);
    }

    public void saveTicker(Ticker ticker) {
        String value = JSON.toJSONString(ticker);
        redissonClient.getBucket(keyForTicker(ticker.getProductId()), StringCodec.INSTANCE).set(value);
        tickerTopic.publishAsync(value);
    }

    private String keyForTicker(String productId) {
        return productId + ".ticker";
    }
}
