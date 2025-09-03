package com.gitbitex.matchingengine.message;

import com.gitbitex.matchingengine.Product;
import lombok.Getter;
import lombok.Setter;

/**
 * ProductMessage
 *
 * - Thuộc nhóm `Message`, đại diện cho thông tin một sản phẩm giao dịch (cặp BASE-QUOTE).
 * - Chứa đối tượng `Product` (vd: BTC-USD).
 * - Được khởi tạo với messageType = PRODUCT.
 */
@Getter
@Setter
public class ProductMessage extends Message {
    private Product product;

    public ProductMessage() {
        this.setMessageType(MessageType.PRODUCT);
    }
}
