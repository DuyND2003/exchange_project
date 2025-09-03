package com.gitbitex.marketdata.orderbook;

import com.gitbitex.matchingengine.Order;
import com.gitbitex.matchingengine.OrderBook;
import lombok.Getter;
import lombok.Setter;

import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;

/**
 * L3OrderBook
 *
 * Layer: Domain Model (Market Data Representation – Full Depth)
 *
 * Nhiệm vụ chính:
 * - Biểu diễn OrderBook cấp 3 (Level 3) của một sản phẩm giao dịch.
 * - Lưu trữ toàn bộ chi tiết các order còn tồn tại (mua & bán), bao gồm:
 *      + orderId
 *      + price
 *      + remainingSize
 * - Khác với L2OrderBook (chỉ tổng hợp theo mức giá), L3OrderBook hiển thị từng order cụ thể.
 *
 * Hành vi:
 * - Constructor(OrderBook): Tạo snapshot L3 từ OrderBook gốc, ánh xạ tất cả order đang còn hiệu lực.
 *      + asks: danh sách order phía SELL.
 *      + bids: danh sách order phía BUY.
 *
 * Thành phần bên trong:
 * - Line: Lớp con đại diện cho một order trong OrderBook:
 *      + orderId: định danh duy nhất của order.
 *      + price: giá đặt.
 *      + remainingSize: khối lượng còn lại chưa khớp.
 *
 * Thành phần sử dụng:
 * - FeedMessageListener / SessionManager: có thể phát snapshot L3 tới WebSocket channel "level3".
 * - Trader bot / Client nâng cao: dùng L3 để kiểm tra chi tiết từng order thay vì chỉ nhìn aggregate.
 *
 * => Đây là mô hình dữ liệu Level 3, cung cấp thông tin chi tiết nhất về OrderBook.
 *    L3 thường ít dùng cho UI hiển thị (vì quá nặng), nhưng rất quan trọng cho việc giám sát,
 *    debug, hoặc các chiến lược giao dịch cần theo dõi từng order cụ thể.
 */
@Getter
@Setter
public class L3OrderBook {
    private String productId;
    private long sequence;
    private long tradeId;
    private long time;
    private List<Line> asks;
    private List<Line> bids;

    public L3OrderBook() {
    }

    public L3OrderBook(OrderBook orderBook) {
        this.productId = orderBook.getProductId();
        this.tradeId = orderBook.getTradeSequence();
        this.time = System.currentTimeMillis();
        this.asks = orderBook.getAsks().values().stream()
                .flatMap(x -> x.values().stream())
                .map(Line::new)
                .collect(Collectors.toList());
        this.bids = orderBook.getBids().values().stream()
                .flatMap(x -> x.values().stream())
                .map(Line::new)
                .collect(Collectors.toList());
    }

    public static class Line extends ArrayList<Object> {
        public Line() {
        }

        public Line(Order order) {
            this.add(order.getId());
            this.add(order.getPrice().stripTrailingZeros().toPlainString());
            this.add(order.getRemainingSize().stripTrailingZeros().toPlainString());
        }
    }
}
