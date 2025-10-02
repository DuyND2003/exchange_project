package com.gitbitex.feed.message;

import lombok.Getter;
import lombok.Setter;

import java.util.List;

//Ý nghĩa: Hủy đăng ký kênh trước đó.
//Khi phát: Do client gửi khi rời trang/đổi symbol.
@Getter
@Setter
public class UnsubscribeRequest extends Request {
    private List<String> productIds;
    private List<String> currencyIds;
    private List<String> channels;
}
