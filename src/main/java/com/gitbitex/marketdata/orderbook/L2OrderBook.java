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

@Getter
@Setter
/**
 * ile này đại diện cho Level 2 Order Book (Sổ lệnh cấp 2) —
 * tức là dữ liệu chứa giá mua (bids) và giá bán (asks), được hiển thị ở dạng tổng hợp theo từng mức giá (không phải từng lệnh đơn lẻ).
 *Biểu diễn snapshot (ảnh chụp hiện tại) của order book, bao gồm:
 * asks: danh sách lệnh bán
 * bids: danh sách lệnh mua
 * Mỗi danh sách gồm các dòng (Line) thể hiện [price, size, order_count]
 */
public class L2OrderBook {
    private String productId;
    private long sequence;
    private long time;
    private List<Line> asks = new ArrayList<>(); // Danh sách lệnh bán
    private List<Line> bids = new ArrayList<>(); // Danh sách lệnh mua

    // 👉 Được dùng khi khởi tạo rỗng (ví dụ khi deserialize JSON).
    public L2OrderBook() {
    }

    public L2OrderBook(OrderBook orderBook, int depth) {
        this.productId = orderBook.getProductId();
        this.sequence = orderBook.getSequence();
        this.time = System.currentTimeMillis(); //  // Ghi lại thời gian chụp snapshot

        // Lấy danh sách ASK (giá bán), giới hạn theo độ sâu (depth)
        this.asks = orderBook.getAsks().entrySet().stream()
                .limit(depth)
                .map(x -> new Line(x.getKey(), x.getValue().getRemainingSize(), x.getValue().size()))
                .collect(Collectors.toList());

        // Lấy danh sách BID (giá mua), giới hạn theo độ sâu
        this.bids = orderBook.getBids().entrySet().stream()
                .limit(depth)
                .map(x -> new Line(x.getKey(), x.getValue().getRemainingSize(), x.getValue().size()))
                .collect(Collectors.toList());
    }

    // Tính chênh lệch giữa 2 order book
    @Nullable
    public List<L2OrderBookChange> diff(L2OrderBook newL2OrderBook) {
        if (newL2OrderBook.getSequence() < this.sequence) { // Nếu dữ liệu mới hơn mà sequence thấp hơn → lỗi
            throw new RuntimeException("new l2 order book is too old");
        }
        if (newL2OrderBook.getSequence() == this.sequence) {
            return null; // Không có thay đổi
        }

        List<L2OrderBookChange> changes = new ArrayList<>();
        // So sánh phần ASK (SELL)
        changes.addAll(diff(OrderSide.SELL, this.getAsks(), newL2OrderBook.getAsks()));
        // So sánh phần BID (BUY)
        changes.addAll(diff(OrderSide.BUY, this.getBids(), newL2OrderBook.getBids()));
        return changes;
    }

    // Hàm diff(OrderSide, oldLines, newLines) – So sánh chi tiết từng giá
    private List<L2OrderBookChange> diff(OrderSide side, List<Line> oldLines, List<Line> newLines) {
        // 🧠 Dùng map để dễ tra theo giá
        Map<String, Line> oldLineByPrice = new LinkedHashMap<>();
        Map<String, Line> newLineByPrice = new LinkedHashMap<>();

        for (Line oldLine : oldLines) {
            oldLineByPrice.put(oldLine.getPrice(), oldLine);
        }
        for (Line newLine : newLines) {
            newLineByPrice.put(newLine.getPrice(), newLine);
        }

        List<L2OrderBookChange> changes = new ArrayList<>();

        // 🔹 1️⃣ Kiểm tra giá cũ mà không còn tồn tại → size = 0 (xóa)
        oldLineByPrice.forEach(((oldPrice, oldLine) -> {
            Line newLine = newLineByPrice.get(oldPrice);
            if (newLine == null) {
                L2OrderBookChange change = new L2OrderBookChange(side.name().toLowerCase(), oldPrice, "0");
                changes.add(change);
                // 🔹 2️⃣ Nếu giá vẫn còn nhưng khối lượng khác → cập nhật size
            } else if (!newLine.getSize().equals(oldLine.getSize())) {
                L2OrderBookChange change = new L2OrderBookChange(side.name().toLowerCase(), oldPrice,
                        newLine.getSize());
                changes.add(change);
            }
        }));
        // 🔹 3️⃣ Giá mới mà chưa từng có trong order book → thêm mới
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

        // Mỗi dòng có 3 phần tử: [price, totalSize, orderCount]
        public Line(BigDecimal price, BigDecimal totalSize, int orderCount) {
            add(price);
            add(totalSize);
            add(orderCount);
        }

        public String getPrice() {
            return this.get(0).toString(); // Trả về giá
        }

        public String getSize() {
            return this.get(1).toString();  // Trả về size (khối lượng)
        }
    }
}
