package com.gitbitex.matchingengine.message;

import com.gitbitex.matchingengine.Account;
import lombok.Getter;
import lombok.Setter;
/** AccountMessage: bản tin log từ Matching Engine về biến động số dư
 *  (Account) của 1 user – dùng để persist DB và đẩy realtime (funds). */


@Getter
@Setter
public class AccountMessage extends Message {
    private Account account;

    public AccountMessage() {
        this.setMessageType(MessageType.ACCOUNT);
    }
}
