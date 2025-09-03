package com.gitbitex.matchingengine;

import com.gitbitex.enums.OrderSide;
import lombok.Getter;
import lombok.Setter;

import java.math.BigDecimal;
import java.util.Date;
/**
 * Trade
 * Entity biểu diễn một giao dịch khớp lệnh giữa taker và maker.
 *
 * Thuộc tính chính:
 * - productId: cặp giao dịch (vd: BTC-USD).
 * - sequence: số thứ tự trade trong product.
 * - size: khối lượng khớp (base currency).
 * - funds: tổng giá trị giao dịch (quote currency).
 * - price: giá khớp.
 * - time: thời gian khớp.
 * - side: phía của maker (BUY hoặc SELL).
 * - takerOrderId, makerOrderId: id lệnh taker và maker tham gia trade.
 *
 * Ý nghĩa:
 * - Mỗi Trade là kết quả trực tiếp từ OrderBook.matching().
 * - Được phát sinh thành TradeMessage → lưu DB và broadcast cho client.
 */

@Getter
@Setter
public class Trade {
    private String productId;
    private long sequence;
    private BigDecimal size;
    private BigDecimal funds;
    private BigDecimal price;
    private Date time;
    private OrderSide side;
    private String takerOrderId;
    private String makerOrderId;
}
