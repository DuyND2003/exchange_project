package com.gitbitex.matchingengine;

import java.math.BigDecimal;
import java.util.Comparator;
import java.util.TreeMap;

/**
 * Depth
 * Cấu trúc dữ liệu cho một phía của OrderBook (bids hoặc asks).
 *
 * - Kế thừa TreeMap<BigDecimal, PriceGroupedOrderCollection>:
 *   + Key: price (BigDecimal), được sắp xếp theo comparator (tăng dần cho asks, giảm dần cho bids).
 *   + Value: tập hợp các order tại cùng mức giá (PriceGroupedOrderCollection).
 *
 * Chức năng:
 * - addOrder(): thêm order vào đúng mức giá.
 *   + Nếu chưa có entry tại mức giá → tạo mới PriceGroupedOrderCollection.
 * - removeOrder(): xóa order khỏi mức giá.
 *   + Nếu không còn order nào tại mức giá → xóa luôn entry khỏi TreeMap.
 *
 * Ý nghĩa trong hệ thống:
 * - Một OrderBook gồm 2 Depth:
 *   + asks: lệnh bán, sắp từ giá thấp nhất → cao nhất.
 *   + bids: lệnh mua, sắp từ giá cao nhất → thấp nhất.
 * - Khi Matching Engine khớp lệnh:
 *   + Lấy best bid (giá mua cao nhất) và best ask (giá bán thấp nhất).
 *   + Nếu bid >= ask → tạo Trade, sau đó cập nhật lại Depth (thêm/xóa order).
 *
 * => Depth chính là “cột giá” trong sổ lệnh,
 *    giúp tổ chức order theo mức giá, hỗ trợ thêm/xóa nhanh và duy trì best bid/ask để khớp lệnh hiệu quả.
 */


public class Depth extends TreeMap<BigDecimal, PriceGroupedOrderCollection> {

    public Depth(Comparator<BigDecimal> comparator) {
        super(comparator);
    }

    public void addOrder(Order order) {
        this.computeIfAbsent(order.getPrice(), k -> new PriceGroupedOrderCollection()).put(order.getId(), order);
    }

    public void removeOrder(Order order) {
        var orders = get(order.getPrice());
        if (orders == null) {
            return;
        }
        orders.remove(order.getId());
        if (orders.isEmpty()) {
            remove(order.getPrice());
        }
    }
}
