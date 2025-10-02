package com.gitbitex.matchingengine;

import com.gitbitex.matchingengine.command.PutProductCommand;
import lombok.Getter;
import lombok.Setter;
/**
 * Product
 * Entity biểu diễn một cặp giao dịch (trading pair).
 * - baseCurrency: tài sản cơ sở (vd: BTC).
 * - quoteCurrency: tài sản định giá (vd: USD).
 * - id: định danh duy nhất (vd: BTC-USD).
 *
 * Có thể khởi tạo từ PutProductCommand.
 * Hỗ trợ clone() để copy product khi cần.
 */
// Product: lưu thông tin sản phẩm/cặp giao dịch (VD: BTC-USDT)
// -> Mục đích: giữ cấu hình thị trường, đảm bảo engine khôi phục được các cặp sau restart
@Getter
@Setter
public class Product implements Cloneable {
    private String id;
    private String baseCurrency;
    private String quoteCurrency;

    public Product() {
    }

    public Product(PutProductCommand command) {
        this.id = command.getProductId();
        this.baseCurrency = command.getBaseCurrency();
        this.quoteCurrency = command.getQuoteCurrency();
    }

    @Override
    public Product clone() {
        try {
            return (Product) super.clone();
        } catch (CloneNotSupportedException e) {
            throw new AssertionError();
        }
    }
}
