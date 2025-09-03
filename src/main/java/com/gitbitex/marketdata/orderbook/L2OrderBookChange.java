package com.gitbitex.marketdata.orderbook;

import java.util.ArrayList;

/**
 * L2OrderBookChange
 *
 * Layer: Domain Model (Market Data Delta)
 *
 * Nhiệm vụ chính:
 * - Đại diện cho một thay đổi (delta) trong OrderBook cấp 2 (L2).
 * - Gói gọn thông tin thay đổi ở một mức giá cụ thể: phía (side), giá (price), và khối lượng mới (size).
 * - Được sử dụng khi so sánh hai L2OrderBook liên tiếp để gửi các update thay vì snapshot toàn bộ.
 *
 * Hành vi:
 * - Constructor(side, price, size): Tạo một thay đổi mới.
 *      + side: "buy" hoặc "sell".
 *      + price: mức giá thay đổi.
 *      + size: khối lượng mới tại mức giá đó.
 *          * size = "0" → mức giá bị xoá khỏi OrderBook.
 *          * size > 0 → mức giá được thêm mới hoặc cập nhật khối lượng.
 *
 * Thành phần sử dụng:
 * - L2OrderBook.diff(): sinh ra danh sách L2OrderBookChange khi so sánh old vs new.
 * - FeedMessageListener / SessionManager: broadcast danh sách thay đổi này qua WebSocket channel "level2".
 *
 * => Đây là mô hình dữ liệu nhỏ gọn để truyền tải sự khác biệt trong OrderBook,
 *    giúp client cập nhật real-time hiệu quả mà không cần nhận toàn bộ snapshot.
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
