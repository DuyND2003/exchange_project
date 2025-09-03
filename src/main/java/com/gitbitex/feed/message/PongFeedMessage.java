package com.gitbitex.feed.message;

import lombok.Getter;
import lombok.Setter;

// giữ kết nối ổn định, phát hiện ngắt mạng sớm.
@Getter
@Setter
public class PongFeedMessage {
    private String type;
}
