package com.gitbitex.wallet;

import lombok.Getter;
import lombok.Setter;

import java.math.BigDecimal;

/**
 * Transaction
 *
 * - DTO/Entity biểu diễn một giao dịch nạp/rút tiền của user.
 * - Trường dữ liệu:
 *   + id: định danh duy nhất cho transaction.
 *   + userId: user thực hiện giao dịch.
 *   + sequence: thứ tự xử lý (tăng dần để đảm bảo tính nhất quán).
 *   + currency: loại tiền tệ (BTC, ETH, USDT...).
 *   + amount: số lượng tiền giao dịch.
 *   + submitted: trạng thái đã submit hay chưa.
 *
 * => Được sử dụng trong luồng deposit/withdrawal để theo dõi trạng thái giao dịch.
 */
@Getter
@Setter
public class Transaction {
    private String id;
    private String userId;
    private long sequence;
    private String currency;
    private BigDecimal amount;
    private boolean submitted;
}
