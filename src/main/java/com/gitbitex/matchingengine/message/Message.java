package com.gitbitex.matchingengine.message;

import lombok.Getter;
import lombok.Setter;

/** Message: lớp cơ sở cho mọi bản tin log của engine, mang số sequence và kiểu message (MessageType). */
@Getter
@Setter
public class Message {
    private long sequence;
    private MessageType messageType;
}
