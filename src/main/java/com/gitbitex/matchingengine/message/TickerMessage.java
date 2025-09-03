package com.gitbitex.matchingengine.message;

import com.gitbitex.enums.OrderSide;
import lombok.Getter;
import lombok.Setter;

import java.math.BigDecimal;
import java.util.Date;
/**
 * TickerMessage
 *
 * - Đại diện cho dữ liệu ticker (thông tin thị trường) của một sản phẩm.
 * - Chứa:
 *   + Thông tin giao dịch mới nhất (tradeId, price, side, lastSize, time).
 *   + Số liệu thống kê 24h: open/close/high/low/volume.
 *   + Số liệu thống kê 30d: open/close/high/low/volume.
 * - Dùng để hiển thị giá hiện tại, biến động ngắn hạn và khối lượng giao dịch.
 */
@Getter
@Setter
public class TickerMessage {
    private String productId;
    private long tradeId;
    private long sequence;
    private Date time;
    private BigDecimal price;
    private OrderSide side;
    private BigDecimal lastSize;
    private Long time24h;
    private BigDecimal open24h;
    private BigDecimal close24h;
    private BigDecimal high24h;
    private BigDecimal low24h;
    private BigDecimal volume24h;
    private Long time30d;
    private BigDecimal open30d;
    private BigDecimal close30d;
    private BigDecimal high30d;
    private BigDecimal low30d;
    private BigDecimal volume30d;
}
