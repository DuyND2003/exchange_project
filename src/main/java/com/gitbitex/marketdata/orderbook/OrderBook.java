package com.gitbitex.marketdata.orderbook;

import com.gitbitex.enums.OrderSide;
import com.gitbitex.matchingengine.Depth;
import com.gitbitex.matchingengine.Order;
import lombok.Getter;
import lombok.Setter;

import java.util.Comparator;

/**
 * OrderBook
 *
 * Layer: Domain Model (Core Matching Data Structure)
 *
 * Nhiệm vụ chính:
 * - Biểu diễn sổ lệnh (Order Book) cho một sản phẩm giao dịch (productId).
 * - Quản lý tập hợp các lệnh chờ khớp (open orders) ở cả hai phía:
 *      + bids (BUY): dùng Comparator.reverseOrder() để ưu tiên giá cao nhất.
 *      + asks (SELL): dùng Comparator.naturalOrder() để ưu tiên giá thấp nhất.
 * - Giữ sequence (số thứ tự) để theo dõi trạng thái và đồng bộ các update.
 *
 * Hành vi:
 * - addOrder(order): Thêm order mới vào depth tương ứng (BUY → bids, SELL → asks).
 * - removeOrder(order): Xoá order khỏi depth tương ứng.
 *
 * Thành phần bên trong:
 * - Depth: Cấu trúc dữ liệu lưu trữ các order theo mức giá, bảo đảm sắp xếp đúng theo comparator.
 * - sequence: Số thứ tự thay đổi, dùng để đồng bộ với L2/L3 snapshot và kiểm tra tính mới của dữ liệu.
 *
 * Thành phần sử dụng:
 * - Matching Engine: sử dụng OrderBook để khớp lệnh BUY/SELL.
 * - L2OrderBook & L3OrderBook: tạo snapshot/diff từ OrderBook để gửi tới client qua WebSocket.
 * - Persistence & Feed: đọc dữ liệu từ OrderBook để phát sinh TradeMessage, OrderMessage.
 *
 * => Đây là cấu trúc trung tâm của cơ chế khớp lệnh trong sàn.
 *    Nó quản lý dữ liệu thô về tất cả lệnh đang chờ, là nguồn gốc để sinh ra các mô hình
 *    cấp cao hơn (L2/L3) và là nền tảng để Matching Engine hoạt động chính xác.
 */

@Getter
public class OrderBook {
    private final String productId;
    private final Depth asks = new Depth(Comparator.naturalOrder());
    private final Depth bids = new Depth(Comparator.reverseOrder());
    @Setter
    private long sequence;

    public OrderBook(String productId) {
        this.productId = productId;
    }

    public OrderBook(String productId, long sequence) {
        this.productId = productId;
        this.sequence = sequence;
    }

    public void addOrder(Order order) {
        var depth = order.getSide() == OrderSide.BUY ? bids : asks;
        depth.addOrder(order);
    }

    public void removeOrder(Order order) {
        var depth = order.getSide() == OrderSide.BUY ? bids : asks;
        depth.removeOrder(order);
    }
}
