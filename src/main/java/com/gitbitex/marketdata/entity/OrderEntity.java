package com.gitbitex.marketdata.entity;

import com.gitbitex.enums.OrderSide;
import com.gitbitex.enums.OrderStatus;
import com.gitbitex.enums.OrderType;
import lombok.Getter;
import lombok.Setter;

import java.math.BigDecimal;
import java.util.Date;

/*
OrderEntity chính là lệnh giao dịch của user trong sàn.
Nó giữ toàn bộ trạng thái: đặt lúc nào, khớp bao nhiêu, phí, tình trạng...
Là bảng trung tâm của hệ thống khớp lệnh.
 */
@Getter
@Setter
public class OrderEntity {
    private String id;
    private Date createdAt;
    private Date updatedAt;
    private long sequence; // Thứ tự để đảm bảo sắp xếp (matching engine log)
    private String productId; // Cặp giao dịch: BTC-USDT, ETH-VND
    private String userId; // User nào đặt lệnh
    private String clientOid; // Client Order ID (idempotency key, do client sinh ra)
    private Date time;  // Thời điểm order gửi vào hệ thống
    private BigDecimal size;  // Khối lượng đặt (BTC)
    private BigDecimal funds; // Tổng giá trị order (size * price)
    private BigDecimal filledSize; // Đã khớp bao nhiêu khối lượng
    private BigDecimal executedValue; // Giá trị đã khớp (size * price thực tế)
    private BigDecimal price;  // Giá đặt
    private BigDecimal fillFees; // Phí đã tính
    private OrderType type;      // LIMIT / MARKET
    private OrderSide side;  // BUY / SELL
    private OrderStatus status; // OPEN / FILLED / CANCELED / EXPIRED
    /**
     * Time in force policies provide guarantees about the lifetime of an order. There are four policies: good till
     * canceled GTC, good till time GTT, immediate or cancel IOC, and fill or kill FOK.
     * <p>
     * GTC Good till canceled orders remain open on the book until canceled. This is the default behavior if no policy
     * is specified.
     * <p>
     * GTT Good till time orders remain open on the book until canceled or the allotted cancel_after is depleted on
     * the matching engine. GTT orders are guaranteed to cancel before any other order is processed after the
     * cancel_after timestamp which is returned by the API. A day is considered 24 hours.
     * <p>
     * IOC Immediate or cancel orders instantly cancel the remaining size of the limit order instead of opening it
     * on the book.
     * <p>
     * FOK Fill or kill orders are rejected if the entire size cannot be matched.
     */
    private String timeInForce;
    private boolean settled; // Order đã tất toán (settled) hay chưa
    /**
     * The post-only flag indicates that the order should only make liquidity. If any part of the order results in
     * taking liquidity, the order will be rejected and no part of it will execute.
     */
    private boolean postOnly;

}


