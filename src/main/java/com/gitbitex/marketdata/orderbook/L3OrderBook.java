package com.gitbitex.marketdata.orderbook;

import com.gitbitex.matchingengine.Order;
import com.gitbitex.matchingengine.OrderBook;
import lombok.Getter;
import lombok.Setter;

import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;

@Getter
@Setter
/**
 * Cung cấp toàn bộ danh sách các lệnh đang mở (open orders) của một sản phẩm (productId), bao gồm:
 * Mỗi lệnh có id, price, remainingSize
 * Khác với L2 (group theo giá), L3 hiển thị từng lệnh một.
 */
public class L3OrderBook {
    private String productId;
    private long sequence;
    private long tradeId;
    private long time;
    private List<Line> asks;    // Danh sách lệnh SELL (ask orders)
    private List<Line> bids;    // Danh sách lệnh BUY (bid orders)

    public L3OrderBook() {
    }

    public L3OrderBook(OrderBook orderBook) {
        this.productId = orderBook.getProductId();
        this.tradeId = orderBook.getTradeSequence();
        this.time = System.currentTimeMillis();
        this.asks = orderBook.getAsks().values().stream()
                // Gộp tất cả các map con (theo giá), orderBook.getAsks() có dạng: Map<BigDecimal, Map<String, Order>>,  key = price, value = map các order tại giá đó
                .flatMap(x -> x.values().stream())
                // Chuyển từng order thành Line
                .map(Line::new)
                .collect(Collectors.toList());
        this.bids = orderBook.getBids().values().stream()
                .flatMap(x -> x.values().stream())
                .map(Line::new)
                .collect(Collectors.toList());
    }
    // Line kế thừa ArrayList<Object> → để xuất JSON ra dạng mảng, không phải object.
    public static class Line extends ArrayList<Object> {
        public Line() {
        }

        // Tạo dòng dữ liệu từ một Order cụ thể
        public Line(Order order) {
            this.add(order.getId());
            this.add(order.getPrice().stripTrailingZeros().toPlainString());
            this.add(order.getRemainingSize().stripTrailingZeros().toPlainString());
        }
    }
}
