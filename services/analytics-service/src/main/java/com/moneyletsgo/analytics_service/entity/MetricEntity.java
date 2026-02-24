package com.moneyletsgo.analytics_service.entity;

import jakarta.persistence.*;

import java.time.Instant;

@Entity
@Table(
        name = "an_metrics",
        // @Index는 필수는 아니지만, 나중에 “심볼+시간”으로 조회할 때 성능 좋아짐.
        indexes = {
                @Index(name = "idx_an_metrics_symbol_event_time", columnList = "symbol, eventTime")
        }
)
public class MetricEntity {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    // 중복 방지 핵심 키: ingestion에서 온 tick의 eventId를 그대로 저장
    @Column(nullable = false, unique = true, length = 64)
    private String eventId;

    @Column(nullable = false)
    private String symbol;

    @Column(nullable = false)
    private Instant eventTime;

    private double spread;
    private double zScore;
    private double last;

    @Column(nullable = false)
    private Instant createdAt;

    protected MetricEntity() {
        // JPA용 기본 생성자
    }

    public MetricEntity(
            String eventId,
            String symbol,
            Instant eventTime,
            double spread,
            double zScore,
            double last
    ) {
        this.eventId = eventId;
        this.symbol = symbol;
        this.eventTime = eventTime;
        this.spread = spread;
        this.zScore = zScore;
        this.last = last;
    }

    @PrePersist
    public void prePersist() {
        this.createdAt = Instant.now();
    }
}
