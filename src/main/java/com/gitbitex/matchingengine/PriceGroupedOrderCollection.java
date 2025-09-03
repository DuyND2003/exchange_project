package com.gitbitex.matchingengine;

import lombok.Getter;

import java.math.BigDecimal;
import java.util.LinkedHashMap;

/**
 * PriceGroupedOrderCollection
 *
 * Gom nhóm các order tại cùng một mức giá trong Depth (OrderBook).
 * - Kế thừa LinkedHashMap<orderId, Order> để duy trì thứ tự chèn (FIFO cho matching).
 *
 * Chức năng:
 * - addOrder(): thêm order mới vào nhóm theo orderId.
 * - decrRemainingSize(): (placeholder, hiện không dùng) – dự kiến giảm remainingSize khi khớp lệnh.
 * - getRemainingSize(): tính tổng remainingSize của tất cả order trong nhóm (tổng volume ở mức giá này).
 *
 * Ý nghĩa:
 * - Một PriceGroupedOrderCollection đại diện cho “hàng đợi” order cùng giá.
 * - Được quản lý bởi Depth (asks/bids).
 * - Khi khớp lệnh:
 *   + Lấy ra order trong nhóm theo FIFO.
 *   + Cập nhật remainingSize, remove khi FILLED/CANCELLED.
 */

@Getter
public class PriceGroupedOrderCollection extends LinkedHashMap<String, Order> {
    //public BigDecimal remainingSize = BigDecimal.ZERO;

    public void addOrder(Order order) {
        put(order.getId(), order);
        //remainingSize = remainingSize.add(order.getRemainingSize());
    }

    public void decrRemainingSize(BigDecimal size) {
        //remainingSize=remainingSize.subtract(size);
    }

    public BigDecimal getRemainingSize() {
        return values().stream()
                .map(Order::getRemainingSize)
                .reduce(BigDecimal::add)
                .get();
    }
}
