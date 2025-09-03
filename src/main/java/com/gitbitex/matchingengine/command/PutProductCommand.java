package com.gitbitex.matchingengine.command;

import lombok.Getter;
import lombok.Setter;

/**
 * PutProductCommand
 * Command để thêm một sản phẩm/cặp giao dịch mới (base/quote).
 * Gửi từ API → Kafka → Matching Engine để đăng ký product.
 */
@Getter
@Setter
public class PutProductCommand extends Command {
    private String productId;
    private String baseCurrency;
    private String quoteCurrency;

    public PutProductCommand() {
        this.setType(CommandType.PUT_PRODUCT);
    }
}
