package com.gitbitex.marketdata.orderbook;

import com.gitbitex.enums.OrderSide;
import lombok.Getter;
import lombok.Setter;
import org.springframework.lang.Nullable;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

/**
 * L2OrderBook
 *
 * Layer: Domain Model (Market Data Representation)
 *
 * Nhiệm vụ chính:
 * - Biểu diễn OrderBook cấp 2 (Level 2), gồm danh sách lệnh mua (bids) và bán (asks) theo từng mức giá.
 * - Dùng để tạo snapshot OrderBook với độ sâu giới hạn (depth).
 * - Hỗ trợ tính toán sự khác biệt (diff) giữa hai L2OrderBook liên tiếp để phát sinh thay đổi gửi tới client.
 *
 * Hành vi:
 * - Constructor(OrderBook, depth): Tạo L2OrderBook từ OrderBook gốc, chỉ lấy depth mức giá cao/thấp nhất.
 * - diff(newL2OrderBook): So sánh với L2OrderBook mới → trả về danh sách thay đổi (thêm, sửa, xoá).
 * - diff(OrderSide, oldLines, newLines): So sánh riêng theo từng phía (BUY/SELL) để tìm sự khác biệt.
 *
 * Thành phần bên trong:
 * - Line: Lớp con đại diện cho một mức giá trong OrderBook, gồm:
 *      + price: giá.
 *      + size: tổng khối lượng tại mức giá.
 *      + orderCount: số lượng order tại mức giá đó.
 *
 * Thành phần sử dụng:
 * - FeedMessageListener / SessionManager: phát snapshot hoặc diff của L2OrderBook cho WebSocket channel "level2".
 * - Matching Engine / Persistence: sinh ra OrderBook, từ đó tạo L2OrderBook để gửi xuống client.
 *
 * => Đây là mô hình dữ liệu trung gian để truyền tải thông tin OrderBook Level 2 đến client,
 *    hỗ trợ cả dạng snapshot toàn bộ và diff incremental, giúp tối ưu băng thông và cập nhật real-time hiệu quả.
 */
@Getter
@Setter
public class L2OrderBook {
    private String productId;
    private long sequence;
    private long time;
    private List<Line> asks = new ArrayList<>();
    private List<Line> bids = new ArrayList<>();

    public L2OrderBook() {
    }

    public L2OrderBook(OrderBook orderBook, int depth) {
        this.productId = orderBook.getProductId();
        this.sequence = orderBook.getSequence();
        this.time = System.currentTimeMillis();
        this.asks = orderBook.getAsks().entrySet().stream()
                .limit(depth)
                .map(x -> new Line(x.getKey(), x.getValue().getRemainingSize(), x.getValue().size()))
                .collect(Collectors.toList());
        this.bids = orderBook.getBids().entrySet().stream()
                .limit(depth)
                .map(x -> new Line(x.getKey(), x.getValue().getRemainingSize(), x.getValue().size()))
                .collect(Collectors.toList());
    }

    @Nullable
    public List<L2OrderBookChange> diff(L2OrderBook newL2OrderBook) {
        if (newL2OrderBook.getSequence() < this.sequence) {
            throw new RuntimeException("new l2 order book is too old");
        }
        if (newL2OrderBook.getSequence() == this.sequence) {
            return null;
        }

        List<L2OrderBookChange> changes = new ArrayList<>();
        changes.addAll(diff(OrderSide.SELL, this.getAsks(), newL2OrderBook.getAsks()));
        changes.addAll(diff(OrderSide.BUY, this.getBids(), newL2OrderBook.getBids()));
        return changes;
    }

    private List<L2OrderBookChange> diff(OrderSide side, List<Line> oldLines, List<Line> newLines) {
        Map<String, Line> oldLineByPrice = new LinkedHashMap<>();
        Map<String, Line> newLineByPrice = new LinkedHashMap<>();
        for (Line oldLine : oldLines) {
            oldLineByPrice.put(oldLine.getPrice(), oldLine);
        }
        for (Line newLine : newLines) {
            newLineByPrice.put(newLine.getPrice(), newLine);
        }

        List<L2OrderBookChange> changes = new ArrayList<>();
        oldLineByPrice.forEach(((oldPrice, oldLine) -> {
            Line newLine = newLineByPrice.get(oldPrice);
            if (newLine == null) {
                L2OrderBookChange change = new L2OrderBookChange(side.name().toLowerCase(), oldPrice, "0");
                changes.add(change);
            } else if (!newLine.getSize().equals(oldLine.getSize())) {
                L2OrderBookChange change = new L2OrderBookChange(side.name().toLowerCase(), oldPrice,
                        newLine.getSize());
                changes.add(change);
            }
        }));
        newLineByPrice.forEach((newPrice, newLine) -> {
            Line oldLine = oldLineByPrice.get(newPrice);
            if (oldLine == null) {
                L2OrderBookChange change = new L2OrderBookChange(side.name().toLowerCase(), newPrice,
                        newLine.getSize());
                changes.add(change);
            }
        });
        return changes;
    }

    public static class Line extends ArrayList<Object> {
        public Line() {
        }

        public Line(BigDecimal price, BigDecimal totalSize, int orderCount) {
            add(price);
            add(totalSize);
            add(orderCount);
        }

        public String getPrice() {
            return this.get(0).toString();
        }

        public String getSize() {
            return this.get(1).toString();
        }
    }
}
