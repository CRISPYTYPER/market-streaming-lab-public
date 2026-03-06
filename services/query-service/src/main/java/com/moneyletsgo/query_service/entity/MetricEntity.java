package com.moneyletsgo.query_service.entity;

import jakarta.persistence.*;

import java.time.Instant;

// analytics-service의 MetricEntity를 query-service에서는 거의 비슷하게 가져가되,
// 조회 전용 엔티티처럼 단순하게 두기.
@Entity
@Table(
        name = "an_metrics",
        // @Index는 필수는 아니지만, 나중에 “심볼+시간”으로 조회할 때 성능 좋아짐.
        indexes = {
                @Index(name = "idx_an_metrics_symbo_event_time", columnList = "symbol, eventTime")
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

    public Long getId() {
        return id;
    }

    public String getEventId() {
        return eventId;
    }

    public String getSymbol() {
        return symbol;
    }

    public Instant getEventTime() {
        return eventTime;
    }

    public double getSpread() {
        return spread;
    }

    public double getZScore() {
        return zScore;
    }

    public double getLast() {
        return last;
    }

    public Instant getCreatedAt() {
        return createdAt;
    }
}
