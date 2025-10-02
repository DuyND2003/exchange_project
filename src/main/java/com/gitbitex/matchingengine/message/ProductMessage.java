package com.gitbitex.matchingengine.message;

import com.gitbitex.matchingengine.Product;
import lombok.Getter;
import lombok.Setter;

/** ProductMessage: bản tin cấu hình/đồng bộ product (cặp giao dịch) từ engine – dùng khi thêm/sửa product. */

@Getter
@Setter
public class ProductMessage extends Message {
    private Product product;

    public ProductMessage() {
        this.setMessageType(MessageType.PRODUCT);
    }
}
