package com.moneyletsgo.alert_service.consumer;

import com.moneyletsgo.alert_service.rule.AlertRuleEngine;
import com.moneyletsgo.alert_service.service.AlertService;
import com.moneyletsgo.common.event.MetricEvent;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import tools.jackson.databind.ObjectMapper;

/**
 * MetricAlertConsumer
 *
 * Kafka 토픽 "an.metrics.v1"에서 MetricEvent를 소비하여
 * AlertRuleEngine으로 평가한 후, 알림이 필요한 경우 AlertService로 전달하는 컴포넌트.
 *
 * ✔ 목적
 * - Kafka에서 실시간으로 분석된 지표(MetricEvent)를 수신
 * - AlertRuleEngine을 통해 알림 발생 여부 판단
 * - 알림이 필요한 경우, AlertService로 AlertRequest 전달
 *
 * ✔ 설계 철학
 * - 단일 책임 원칙(SRP): Kafka 소비와 알림 평가/전달을 명확히 분리
 * - 예외 처리: JSON 파싱 오류 등 예외 상황에 대한 적절한 로깅과 처리 필요
 * - 확장성: 향후 다른 유형의 이벤트나 추가적인 평가 로직이 필요할 때 쉽게 확장 가능하도록 설계
 *
 * ✔ 위치
 * - alert-service 내부에서 Kafka 소비를 담당하는 컴포넌트로 위치
 */
@Component
public class MetricAlertConsumer {

    private static final String IN_TOPIC = "an.metrics.v1";

    private final ObjectMapper objectMapper;
    private final AlertRuleEngine ruleEngine;
    private final AlertService alertService;

    private final Counter eventsConsumed; // Kafka에서 받은 이벤트 수

    public MetricAlertConsumer(ObjectMapper objectMapper, AlertRuleEngine ruleEngine, AlertService alertService, MeterRegistry meterRegistry) {
        this.objectMapper = objectMapper;
        this.ruleEngine = ruleEngine;
        this.alertService = alertService;
        this.eventsConsumed = Counter.builder("alert_incoming_events_total").register(meterRegistry);
    }

    @KafkaListener(topics = IN_TOPIC)
    public void onMetric(String payload) throws Exception {
        MetricEvent e = objectMapper.readValue(payload, MetricEvent.class);

        eventsConsumed.increment();
        ruleEngine.evaluate(e).ifPresent(alertService::send);
    }
}
