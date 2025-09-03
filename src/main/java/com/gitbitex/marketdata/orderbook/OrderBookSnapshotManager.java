package com.gitbitex.marketdata.orderbook;

import com.alibaba.fastjson.JSON;
import lombok.extern.slf4j.Slf4j;
import org.redisson.api.RTopic;
import org.redisson.api.RedissonClient;
import org.redisson.client.codec.StringCodec;
import org.springframework.stereotype.Component;

/**
 * OrderBookSnapshotManager
 *
 * Layer: Infrastructure Service (Cache & Snapshot Management)
 *
 * Nhiệm vụ chính:
 * - Lưu trữ và truy xuất snapshot OrderBook (L1/L2/L2Batch/L3) vào Redis.
 * - Đảm bảo các component khác (Feed, WebSocket, Matching Engine) có thể lấy snapshot nhanh,
 *   thay vì phải tính toán lại từ OrderBook gốc.
 * - Phát sự kiện notify (publish) khi có L2Batch snapshot mới để các listener cập nhật real-time.
 *
 * Hành vi:
 * - saveL3OrderBook(l3): Lưu snapshot L3 đầy đủ (chi tiết từng order) vào Redis.
 * - getL3OrderBook(productId): Lấy snapshot L3 từ Redis.
 *
 * - saveL2OrderBook(l2): Lưu snapshot L2 (aggregate depth) vào Redis (async).
 * - getL2OrderBook(productId): Lấy snapshot L2 từ Redis.
 *
 * - saveL2BatchOrderBook(l2): Lưu snapshot L2 vào Redis và đồng thời publish thông báo qua topic "l2_batch".
 * - getL2BatchOrderBook(productId): Lấy snapshot L2 batch từ Redis.
 *
 * - getL1OrderBook(productId): Lấy snapshot L1 (best bid/ask) từ Redis.
 *
 * Thành phần sử dụng:
 * - FeedMessageListener: có thể đọc snapshot từ Redis để broadcast WebSocket cho client.
 * - Matching Engine / Persistence: cập nhật snapshot sau mỗi lần khớp lệnh.
 * - Trader UI / Bot: nhận thông tin snapshot qua WebSocket hoặc API để hiển thị OrderBook.
 *
 * => Đây là dịch vụ trung gian quan trọng, dùng Redis như bộ nhớ đệm để:
 *    + Truy xuất nhanh trạng thái OrderBook ở nhiều cấp độ (L1/L2/L2Batch/L3).
 *    + Hỗ trợ real-time feed bằng cách publish notify khi có batch update.
 *    + Giảm tải cho Matching Engine, tránh tính toán lại OrderBook mỗi lần client subscribe.
 */

@Component
@Slf4j
public class OrderBookSnapshotManager {
    private final RedissonClient redissonClient;
    private final RTopic l2BatchNotifyTopic;

    public OrderBookSnapshotManager(RedissonClient redissonClient) {
        this.redissonClient = redissonClient;
        this.l2BatchNotifyTopic = redissonClient.getTopic("l2_batch", StringCodec.INSTANCE);
    }

    public void saveL3OrderBook(L3OrderBook l3OrderBook) {
        redissonClient.getBucket(keyForL3(l3OrderBook.getProductId()), StringCodec.INSTANCE).set(
                JSON.toJSONString(l3OrderBook));
    }

    public L3OrderBook getL3OrderBook(String productId) {
        Object o = redissonClient.getBucket(keyForL3(productId), StringCodec.INSTANCE).get();
        if (o == null) {
            return null;
        }
        return JSON.parseObject(o.toString(), L3OrderBook.class);
    }

    public void saveL2OrderBook(L2OrderBook l2OrderBook) {
        redissonClient.getBucket(keyForL2(l2OrderBook.getProductId()), StringCodec.INSTANCE).setAsync(
                JSON.toJSONString(l2OrderBook));
    }

    public L2OrderBook getL2OrderBook(String productId) {
        Object o = redissonClient.getBucket(keyForL2(productId), StringCodec.INSTANCE).get();
        if (o == null) {
            return null;
        }
        return JSON.parseObject(o.toString(), L2OrderBook.class);
    }

    public void saveL2BatchOrderBook(L2OrderBook l2OrderBook) {
        String data = JSON.toJSONString(l2OrderBook);
        redissonClient.getBucket(keyForL2Batch(l2OrderBook.getProductId()), StringCodec.INSTANCE)
                .setAsync(data);
        l2BatchNotifyTopic.publishAsync(data);
    }

    public L2OrderBook getL2BatchOrderBook(String productId) {
        Object o = redissonClient.getBucket(keyForL2Batch(productId), StringCodec.INSTANCE).get();
        if (o == null) {
            return null;
        }
        return JSON.parseObject(o.toString(), L2OrderBook.class);
    }

    public L2OrderBook getL1OrderBook(String productId) {
        Object o = redissonClient.getBucket(keyForL1(productId), StringCodec.INSTANCE).get();
        if (o == null) {
            return null;
        }
        return JSON.parseObject(o.toString(), L2OrderBook.class);
    }

    private String keyForL1(String productId) {
        return productId + ".l1_order_book";
    }

    private String keyForL2(String productId) {
        return productId + ".l2_order_book";
    }

    private String keyForL2Batch(String productId) {
        return productId + ".l2_batch_order_book";
    }

    private String keyForL3(String productId) {
        return productId + ".l3_order_book";
    }
}
