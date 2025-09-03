package com.gitbitex.feed.message;

import lombok.Getter;
import lombok.Setter;

// bắn thông tin tài khoản khi thay đổi số dư.
@Getter
@Setter
public class AccountFeedMessage {
    private String type = "funds";
    private String productId;
    private String userId;
    private String currencyCode;
    private String available;
    private String hold;
}
