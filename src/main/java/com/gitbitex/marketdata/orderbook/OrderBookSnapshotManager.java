package com.gitbitex.marketdata.orderbook;

import com.alibaba.fastjson.JSON;
import lombok.extern.slf4j.Slf4j;
import org.redisson.api.RTopic;
import org.redisson.api.RedissonClient;
import org.redisson.client.codec.StringCodec;
import org.springframework.stereotype.Component;

@Component
@Slf4j
/**
 * Nó chịu trách nhiệm lưu trữ (cache) và phát tán (broadcast) trạng thái mới nhất của Order Book (L1, L2, L3) qua Redis bằng Redisson.
 * Lưu snapshot của sổ lệnh (Order Book) theo từng cấp (L1, L2, L3) vào Redis.
 * Phục hồi Order Book sau khi engine khởi động lại (crash recovery).
 * Phát thông báo realtime qua Redis Pub/Sub (l2_batch topic) để các service khác hoặc frontend biết có update mới.
 */
public class OrderBookSnapshotManager {
    // client kết nối đến Redis.
    private final RedissonClient redissonClient;
    // Redis pub/sub channel dùng để phát thông báo khi có cập nhật L2 order book.
    private final RTopic l2BatchNotifyTopic;

    //Lưu Redis client.
    //Đăng ký topic "l2_batch", là kênh dùng để phát update realtime L2 order book (ví dụ cho frontend WebSocket).
    public OrderBookSnapshotManager(RedissonClient redissonClient) {
        this.redissonClient = redissonClient;
        this.l2BatchNotifyTopic = redissonClient.getTopic("l2_batch", StringCodec.INSTANCE);
    }

    // lưu bản snapshot đầy đủ (từng order) vào Redis bucket (key dạng BTC-USDT.l3_order_book).
    public void saveL3OrderBook(L3OrderBook l3OrderBook) {
        redissonClient.getBucket(keyForL3(l3OrderBook.getProductId()), StringCodec.INSTANCE).set(
                JSON.toJSONString(l3OrderBook));
    }

    // đọc lại snapshot khi cần khôi phục engine hoặc gửi cho frontend.
    public L3OrderBook getL3OrderBook(String productId) {
        Object o = redissonClient.getBucket(keyForL3(productId), StringCodec.INSTANCE).get();
        if (o == null) {
            return null;
        }
        return JSON.parseObject(o.toString(), L3OrderBook.class);
    }

    // Lưu L2 snapshot (giá và khối lượng tổng hợp) vào Redis.
    // setAsync() giúp ghi dữ liệu không đồng bộ, tránh chặn thread.
    public void saveL2OrderBook(L2OrderBook l2OrderBook) {
        redissonClient.getBucket(keyForL2(l2OrderBook.getProductId()), StringCodec.INSTANCE).setAsync(
                JSON.toJSONString(l2OrderBook));
    }

    // đọc lại snapshot khi cần khôi phục engine hoặc gửi cho frontend.
    public L2OrderBook getL2OrderBook(String productId) {
        Object o = redissonClient.getBucket(keyForL2(productId), StringCodec.INSTANCE).get();
        if (o == null) {
            return null;
        }
        return JSON.parseObject(o.toString(), L2OrderBook.class);
    }

    //Lưu bản L2 batch mới nhất vào Redis.
    //Sau đó publish message lên topic "l2_batch" để:
    //Các FeedListener hoặc WebSocket service biết rằng có dữ liệu mới.
    //Tránh polling (các service khác chỉ cần subscribe topic này).
    public void saveL2BatchOrderBook(L2OrderBook l2OrderBook) {
        String data = JSON.toJSONString(l2OrderBook);
        redissonClient.getBucket(keyForL2Batch(l2OrderBook.getProductId()), StringCodec.INSTANCE)
                .setAsync(data);
        l2BatchNotifyTopic.publishAsync(data);
    }

    // Dùng để lấy snapshot mới nhất từ Redis (ví dụ khi client WebSocket vừa subscribe “level2”).
    public L2OrderBook getL2BatchOrderBook(String productId) {
        Object o = redissonClient.getBucket(keyForL2Batch(productId), StringCodec.INSTANCE).get();
        if (o == null) {
            return null;
        }
        return JSON.parseObject(o.toString(), L2OrderBook.class);
    }

    //Trả về bản đơn giản nhất (chỉ chứa top bid và top ask).
    //Dù cùng kiểu L2OrderBook, nhưng chỉ giữ 1 cấp giá.
    public L2OrderBook getL1OrderBook(String productId) {
        Object o = redissonClient.getBucket(keyForL1(productId), StringCodec.INSTANCE).get();
        if (o == null) {
            return null;
        }
        return JSON.parseObject(o.toString(), L2OrderBook.class);
    }

    // Các hàm tạo key Redis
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
