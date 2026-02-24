package com.moneyletsgo.alert_service.entity;

import jakarta.persistence.*;

import java.time.Instant;

@Entity
@Table(name = "al_alert_logs",
        indexes = {
//        향후 여러 채널로 동시 전송할 수 있게도 확장하기 위해서 eventId에만 unique 걸지 않고 채널과 조합해서 걸음.
                @Index(name = "idx_alert_event_channel", columnList = "metricEventId, channel", unique = true)
        })
public class AlertLogEntity {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(nullable = false)
    private String metricEventId;

    @Column(nullable = false)
    private String symbol;

    @Column(nullable = false)
    private Instant eventTime;

    @Column(nullable = false)
    private String channel; // TELEGRAM, SLACK 등

    @Column(nullable = false)
    private String status; // SENT / FAILED

    @Column(nullable = false, length = 1000)
    private String message;

    @Column(nullable = false)
    private Instant createdAt;

    protected AlertLogEntity() {
        // JPA용 기본 생성자
    }

    public AlertLogEntity(
            String metricEventId,
            String symbol,
            Instant eventTime,
            String channel,
            String status,
            String message
    ) {
        this.metricEventId = metricEventId;
        this.symbol = symbol;
        this.eventTime = eventTime;
        this.channel = channel;
        this.status = status;
        this.message = message;
    }

    @PrePersist
    public void prePersist() {
        this.createdAt = Instant.now();
    }
}
