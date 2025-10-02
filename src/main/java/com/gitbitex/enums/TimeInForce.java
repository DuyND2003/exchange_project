package com.gitbitex.enums;

/**
 * TimeInForce: xác định thời gian hiệu lực của một lệnh (Order)
 * trong hệ thống giao dịch. Đây là tiêu chuẩn phổ biến trong chứng khoán
 * và thị trường crypto.
 */
public enum TimeInForce {
    /**
     * GTC - Good Till Cancelled
     * Lệnh sẽ tồn tại cho đến khi:
     *   - Được khớp hoàn toàn, hoặc
     *   - Bị người dùng hủy thủ công.
     * Nếu chưa khớp ngay -> lệnh sẽ nằm trong order book chờ khớp.
     * Ví dụ: Đặt mua BTC ở 55,000 USDT GTC, lệnh sẽ chờ đến khi có người bán khớp giá đó.
     */
    GTC,
    /**
     * GTT - Good Till Time
     * Lệnh có hiệu lực cho đến một thời điểm được chỉ định.
     * Nếu đến thời hạn mà chưa được khớp -> tự động hủy.
     * Ví dụ: Đặt bán BTC ở 65,000 USDT GTT (hết hạn vào 23:59 hôm nay).
     */
    GTT,
    /**
     * IOC - Immediate Or Cancel
     * Lệnh phải được khớp ngay lập tức phần nào có thể khớp.
     * Phần còn lại chưa khớp -> sẽ bị hủy ngay lập tức.
     * Ví dụ: Đặt mua 10 BTC ở 60,000 USDT IOC, nhưng order book chỉ có 3 BTC -> khớp 3, hủy 7.
     */
    IOC,

    /**
     * FOK - Fill Or Kill
     * Lệnh chỉ khớp nếu có thể khớp toàn bộ ngay lập tức.
     * Nếu không khớp đủ khối lượng yêu cầu -> hủy toàn bộ lệnh.
     * Ví dụ: Đặt mua 10 BTC ở 60,000 USDT FOK, nếu chỉ có 9 BTC trong order book -> lệnh bị hủy hoàn toàn.
     */
    FOK,
}
