package com.gitbitex.feed.message;

import lombok.Getter;
import lombok.Setter;

import java.util.List;

//Ý nghĩa: Client đăng ký productIds/currencyIds/channels muốn nhận.
//Khi phát: Do client gửi sau khi mở WS/đổi màn hình.
//Xử lý server: validate tham số → đính user vào kênh tương ứng (ví dụ BTC-USDT.level2, userId.currency.funds, …).
@Getter
@Setter
public class SubscribeRequest extends Request {
    private List<String> productIds;
    private List<String> currencyIds;
    private List<String> channels;
}
