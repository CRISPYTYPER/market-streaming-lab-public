package com.moneyletsgo.alert_service.rule;

import com.moneyletsgo.alert_service.model.AlertRequest;
import com.moneyletsgo.common.event.MetricEvent;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.util.Optional;

/**
 * AlertRuleEngine
 *
 * MetricEvent를 평가하여 알림 발생 여부를 결정하는 핵심 비즈니스 로직 컴포넌트.
 *
 * ✔ 목적
 * - MetricEvent의 z-score와 spread 값을 기반으로
 *   사전에 정의된 임계값과 비교하여 알림 트리거 여부 판단
 * - 알림 발생 시, AlertRequest 객체로 변환하여 반환
 *
 * ✔ 설계 철학
 * - 단일 책임 원칙(SRP): 오직 "알림 규칙 평가"에만 집중
 * - 구성 가능성: 임계값은 외부 설정으로 주입받아 유연하게 조정 가능
 * - 명확한 출력: Optional<AlertRequest>로 결과를 표현하여
 *   알림 발생 여부와 메시지 생성을 명확히 구분
 *
 * ✔ 위치
 * - alert-service 내부에서 MetricEvent를 처리하는 서비스 계층에서 활용
 */
@Component
public class AlertRuleEngine {

    private final double zThreshold;
    private final double spreadThreshold;

    public AlertRuleEngine(
            @Value("${alert.rules.zscore-threshold}") double zThreshold,
            @Value("${alert.rules.spread-threshold}") double spreadThreshold
    ) {
        this.zThreshold = zThreshold;
        this.spreadThreshold = spreadThreshold;
    }

    public Optional<AlertRequest> evaluate(MetricEvent e) {
        boolean zHit = Math.abs(e.zScore()) >= zThreshold;
        boolean spreadHit = e.spread() >= spreadThreshold;

        if (!zHit && !spreadHit) return Optional.empty();

        String reason = (zHit ? "Z=" + String.format("%.2f", e.zScore()) : "")
                + (zHit && spreadHit ? ", " : "")
                + (spreadHit ? "SPREAD=" + String.format("%.4f", e.spread()) : "");

        String msg = "*ALERT* " + e.symbol()
                + " | " + reason
                + " | last=" + String.format("%.2f", e.last())
                + " | eventTime=" + e.eventTime();

        return Optional.of(new AlertRequest(
                e.eventId(),
                e.symbol(),
                e.eventTime(),
                e.spread(),
                e.zScore(),
                e.last(),
                msg
        ));
    }
}
