package com.gitbitex.marketdata.orderbook;

import com.gitbitex.enums.OrderSide;
import com.gitbitex.matchingengine.Depth;
import com.gitbitex.matchingengine.Order;
import lombok.Getter;
import lombok.Setter;

import java.util.Comparator;

@Getter
/**
 * OrderBook đại diện cho Order Book của một cặp sản phẩm,
 * nơi lưu trữ toàn bộ trạng thái sổ lệnh (Order Book) của từng cặp giao dịch (product).
 */
public class OrderBook {
    private final String productId; // Mỗi cặp giao dịch sẽ có một instance riêng của OrderBook

    //Hai biến asks và bids là các đối tượng kiểu Depth, dùng để lưu tất cả lệnh bán và mua.
    //Depth bên trong thường là một TreeMap<BigDecimal, Map<String, Order>>
    //(sắp xếp theo giá để tìm “best price” nhanh chóng).
    private final Depth asks = new Depth(Comparator.naturalOrder());
    private final Depth bids = new Depth(Comparator.reverseOrder());
    @Setter
    // Mỗi khi có thay đổi trong sổ lệnh (add/remove/match), sequence sẽ tăng lên.
    private long sequence;

    // Dùng khi khởi tạo mới (sequence = 0).
    public OrderBook(String productId) {
        this.productId = productId;
    }

    // Hoặc khởi tạo từ dữ liệu snapshot có sẵn (sequence > 0, ví dụ khi khôi phục engine sau crash).
    public OrderBook(String productId, long sequence) {
        this.productId = productId;
        this.sequence = sequence;
    }

    //Nếu order là BUY → thêm vào bids
    //Nếu order là SELL → thêm vào asks
    //Depth.addOrder() sẽ:
    //Gộp order vào map giá tương ứng (price → map<orderId, Order>)
    //Nếu chưa có giá đó, tạo mới.
    public void addOrder(Order order) {
        var depth = order.getSide() == OrderSide.BUY ? bids : asks;
        depth.addOrder(order);
    }
    //Tìm đúng depth tương ứng theo side
    //Xóa order khỏi map price → (orderId, order)
    //Nếu không còn order nào ở mức giá đó → xóa luôn key price
    public void removeOrder(Order order) {
        var depth = order.getSide() == OrderSide.BUY ? bids : asks;
        depth.removeOrder(order);
    }
}
