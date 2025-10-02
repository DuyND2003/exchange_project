package com.gitbitex.marketdata.entity;

import com.gitbitex.enums.OrderSide;
import lombok.Getter;
import lombok.Setter;

import java.math.BigDecimal;
import java.util.Date;
/*
Khi 1 order khớp → hệ thống tạo Trade (global), sau đó chia thành nhiều Fill cho từng user (taker/maker).
Fill = record giúp tính phí giao dịch, PNL, lịch sử user.
 */
@Getter
@Setter
public class Fill {
    private String id;
    private Date createdAt;
    private Date updatedAt; //
    private String orderId; // Lệnh mà fill này thuộc về
    private long tradeId; // Liên kết trade global (trades.sequence)
    private String productId; // Cặp giao dịch
    private String userId; // User sở hữu fill này
    private BigDecimal size;
    private BigDecimal price;
    private BigDecimal funds; // Giá trị thanh toán (price * size)
    private BigDecimal fee;  // Phí giao dịch cho fill này
    private String liquidity;  // MAKER / TAKER
    private boolean settled; // Đã tất toán chưa
    private OrderSide side;  // BUY / SELL
    private boolean done;  // Fill này đã đóng order chưa?
    private String doneReason; // FILLED / CANCELED / EXPIRED...
}
