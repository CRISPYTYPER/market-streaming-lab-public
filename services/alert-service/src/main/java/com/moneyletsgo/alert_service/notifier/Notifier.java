package com.moneyletsgo.alert_service.notifier;

public interface Notifier {
    void send(String message);
    String channel();
}
