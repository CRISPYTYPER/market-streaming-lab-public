package com.moneyletsgo.common.event;

import java.time.Instant;

/**
 * MetricEvent
 *
 * 우리 시스템에서 "분석 결과(ANALYTICS METRIC)"를 표현하는 표준 이벤트 모델.
 *
 * ✔ 목적
 * - 원시 시장 데이터(TickEvent)를 기반으로 계산된
 *   스프레드, 이상치 점수(z-score) 등의 지표를 외부로 전달
 * - Kafka를 통해 query-service, alert-service 등으로 전파
 * - 실시간 경보 시스템 및 전략 엔진의 입력으로 활용
 *
 * ✔ 설계 철학
 * - 분석 결과 또한 "이벤트"다.
 * - 원본 데이터와 동일하게 계약(Contract)으로 다뤄야
 *   서비스 간 결합도를 낮출 수 있다.
 * - 이벤트는 DB 저장과 무관하게 독립적으로 존재해야 한다.
 *
 * ✔ 위치
 * - common-event 모듈에 두는 이유:
 *   → Kafka 토픽(an.metrics.v1)으로 외부에 공개되는 스키마이기 때문.
 */
public record MetricEvent(
        /**
         * 스키마 버전.
         *
         * 왜 필요한가?
         * - 지표 구조가 변경될 수 있음.
         * - 새로운 필드 추가, 계산 방식 변경 등에 대응하기 위함.
         * - consumer가 버전별 처리 로직을 분기할 수 있다.
         */
        int schemaVersion,

        /**
         * 이벤트 고유 ID (UUID)
         *
         * 왜 필요한가?
         * - 중복 감지
         * - 추적(trace)
         * - 원본 TickEvent와 상관관계 연결 가능
         */
        String eventId,

        /**
         * 이벤트 타입.
         *
         * 예: METRIC
         * 하나의 토픽에 여러 분석 결과 타입을 넣을 경우 대비.
         */
        String type, // "METRIC"

        /**
         * 심볼.
         *
         * 예: BTCUSDT
         * Kafka 파티션 키로 활용 가능.
         * 동일 심볼은 같은 파티션에서 순서 보장 가능.
         */
        String symbol,

        /**
         * 기준 시점.
         *
         * 이 메트릭이 계산된 "시장 시간" 기준.
         * (예: 거래소 timestamp)
         * TickEvent.eventTime을 그대로 사용.
         * 시간 기반 전략 및 백테스트에서 매우 중요.
         */
        Instant eventTime,

        /**
         * 스프레드 값.
         *
         * 단일 거래소 기준: ask - bid
         * 멀티 거래소 기준: exchange 간 가격 차이
         * 시장 미세 구조 분석의 기본 지표.
         */
        double spread,

        /**
         * 이상치 점수 (z-score).
         *
         * 최근 N개 가격을 기준으로
         * 현재 가격이 평균에서 얼마나 떨어져 있는지 나타냄.
         * |z|가 클수록 비정상적 움직임.
         * 실시간 알림/전략 트리거에 활용 가능.
         */

        double zScore,

        /**
         * 마지막 체결 가격.
         *
         * 분석 시점의 가격 스냅샷.
         * 전략 엔진이나 시각화 서비스에서 바로 사용 가능.
         */
        double last
) {
}
