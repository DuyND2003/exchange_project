package com.gitbitex.marketdata.orderbook;

import java.util.ArrayList;

/**
 * mô tả một thay đổi cụ thể trong sổ lệnh (order book) của một sản phẩm khi có khớp lệnh, thêm lệnh, hoặc hủy lệnh.
 * Mỗi L2OrderBookChange là một danh sách 3 phần tử (side, price, size).
 * Việc kế thừa ArrayList<Object> giúp đối tượng này được serialize dễ dàng thành mảng JSON (không phải object JSON).
 */
public class L2OrderBookChange extends ArrayList<Object> {
    public L2OrderBookChange() {
    }

    public L2OrderBookChange(String side, String price, String size) {
        this.add(side);
        this.add(price);
        this.add(size);
    }
}
