package com.moneyletsgo.analytics_service;

import com.moneyletsgo.analytics_service.entity.MetricEntity;
import com.moneyletsgo.analytics_service.repository.MetricRepository;
import com.moneyletsgo.common.event.MetricEvent;
import com.moneyletsgo.common.event.TickEvent;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;
import tools.jackson.databind.ObjectMapper;

import java.util.ArrayDeque;
import java.util.Deque;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

@Component
public class TickAnalyticsConsumer {

    public static final String IN_TOPIC = "md.ticks.v1";
    public static final String OUT_TOPIC = "an.metrics.v1";
    private static final int WINDOW = 120; // 최근 120개(2분) 기준

    private final ObjectMapper objectMapper;
    private final MetricRepository metricRepository;
    private final KafkaTemplate<String, String> kafkaTemplate;

    private final Counter ticksConsumed; // 컨슈머가 받은/파싱 성공한 tick 수
    private final Counter metricsSaved; // DB에 실제로 반영된 건수(중복 제외)
    private final Counter metricsPublished; // 결과 토픽 발행 건수(중복 제외)
    private final Counter duplicateTicks; // 중복으로 들어온 tick 수 (DB 저장 실패한 경우)

    // TODO z-score 이상치 탐지를 위해 z-score가 특정 이상이면 카운트 증가하게끔.(analytics_outliers_total{symbol="BTCUSDT"} 이런식으로)

    // symbol -> 최근 last 가격 윈도우
    private final Map<String, Deque<Double>> windowBySymbol = new ConcurrentHashMap<>();

    public TickAnalyticsConsumer(
            ObjectMapper objectMapper,
            MetricRepository metricRepository,
            KafkaTemplate<String, String> kafkaTemplate,
            MeterRegistry registry
    ) {
        this.objectMapper = objectMapper;
        this.metricRepository = metricRepository;
        this.kafkaTemplate = kafkaTemplate;

        this.ticksConsumed = Counter.builder("analytics_ticks_consumed_total").register(registry);
        this.metricsSaved = Counter.builder("analytics_metrics_saved_total").register(registry);
        this.metricsPublished = Counter.builder("analytics_metrics_published_total").register(registry);
        this.duplicateTicks = Counter.builder("analytics_duplicate_ticks_total").register(registry);
    }

    @KafkaListener(topics = IN_TOPIC)
    public void onTick(String payload) throws Exception {
        // 1) Kafka 메시지(JSON string) -> TickEvent 파싱
        TickEvent tick = objectMapper.readValue(payload, TickEvent.class);
        ticksConsumed.increment(); // 소비된 tick 수 증가

        // 2) 상태 기반 계산 (단일 거래소 버전 스프레드)
        double spread = tick.ask() - tick.bid();

        // 3) 롤링 윈도우 z-score.
        // DB 저장(중복 체크) 성공한 경우에만 window 업데이트 + z-score 계산을 하자.
        double zScore = peekZScore(tick.symbol(), tick.last());

        // 4) Postgres 적재

        try {
            metricRepository.save(new MetricEntity(
                    tick.eventId(),
                    tick.symbol(),
                    tick.eventTime(),
                    spread,
                    zScore,
                    tick.last()
            ));
            metricsSaved.increment(); // 저장된 메트릭 수 증가
        } catch (DataIntegrityViolationException e) {
            // 이미 처리된 tick(eventId) -> 무시 (idempotent consumer)
            duplicateTicks.increment(); // 중복으로 들어온 tick 수 증가
            return;
        }

        // DB 저장이 성공했을 때만 window에 값을 반영
        appendLast(tick.symbol(), tick.last());


        // 5) 결과 이벤트 발행
        MetricEvent metricEvent = new MetricEvent(
                1,
                UUID.randomUUID().toString(),
                "METRIC",
                tick.symbol(),
                tick.eventTime(),
                spread,
                zScore,
                tick.last()
        );

        kafkaTemplate.send(
                OUT_TOPIC,
                tick.symbol(), // 파티션 키로 심볼 사용
                objectMapper.writeValueAsString(metricEvent)
        );

        metricsPublished.increment(); // 발행된 메트릭 수 증가
    }

    private double peekZScore(String symbol, double last) {
        Deque<Double> dq = windowBySymbol.computeIfAbsent(symbol, k -> new ArrayDeque<>(WINDOW));

        // 표본이 너무 적으면 의미가 없으니 0 반환
        if (dq.size() < 10) return 0.0;

        double mean = 0.0;
        for (double v : dq) mean += v;
        mean /= dq.size();

        double var = 0.0;
        for (double v : dq) {
            double d = v - mean;
            var += d * d;
        }

        var /= dq.size();

        double std = Math.sqrt(var);
        if (std < 1e-9) return 0.0; // 표준편차가 너무 작으면 z-score 계산이 불안정하므로 0 반환

        return (last - mean) / std;
    }

    private void appendLast(String symbol, double last) {
        Deque<Double> dq = windowBySymbol.computeIfAbsent(symbol, k -> new ArrayDeque<>(WINDOW));

        if (dq.size() == WINDOW) dq.removeFirst();
        dq.addLast(last);
    }
}
