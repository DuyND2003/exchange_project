package com.gitbitex.feed.message;

import lombok.Getter;
import lombok.Setter;
//Khi phát: sau deposit/withdraw, sau trade (hold/available thay đổi), sau cancel (giải phóng hold).
// bắn thông tin tài khoản khi thay đổi số dư.
//Nguồn: AccountManager / Account persistence.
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
