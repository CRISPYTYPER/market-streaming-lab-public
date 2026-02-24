package com.moneyletsgo.alert_service.model;

import java.time.Instant;

/**
 * AlertRequest
 *
 * alert-service 내부에서 사용하는 "알림 트리거 요청 모델".
 *
 * ✔ 목적
 * - Kafka로부터 수신한 MetricEvent를 기반으로
 *   실제 알림 전송(텔레그램, 슬랙 등)을 수행하기 위한 데이터 구조
 * - 외부 알림 시스템에 전달할 메시지 생성의 입력 모델
 * - 알림 이력 저장(DB 기록) 시에도 활용 가능
 *
 * ✔ 설계 철학
 * - MetricEvent는 "분석 결과 이벤트"
 * - AlertRequest는 "알림 실행을 위한 내부 명령(Command)"
 * - 이벤트(Event)와 실행 요청(Command)을 분리하여
 *   도메인 역할을 명확히 구분한다.
 *
 * ✔ 위치
 * - alert-service 내부 모델로 존재
 * - 외부 Kafka 스키마 계약이 아닌, 서비스 내부 처리 모델
 */
public record AlertRequest (
        /**
         * 원본 MetricEvent ID.
         *
         * 왜 필요한가?
         * - 중복 알림 방지
         * - 추적(trace)
         * - 어떤 분석 이벤트로부터 발생한 알림인지 연결
         */
        String metricEventId,

        /**
         * 심볼.
         *
         * 예: BTCUSDT
         * 어떤 자산에 대한 알림인지 식별.
         */
        String symbol,

        /**
         * 기준 시점 (시장 시간).
         *
         * 이 알림이 발생하게 된 분석의 기준 시간.
         * 백테스트, 로그 분석, 전략 검증 시 중요.
         */
        Instant eventTime,

        /**
         * 스프레드 값.
         *
         * 분석 결과로 계산된 가격 차이.
         * 알림 메시지에 포함될 수 있음.
         */
        double spread,

        /**
         * 이상치 점수 (z-score).
         *
         * 알림 트리거의 핵심 기준.
         * 예:
         * |zScore| > 3 → 이상치 경보 발생
         */
        double zScore,

        /**
         * 이상치 점수 (z-score).
         *
         * 알림 트리거의 핵심 기준.
         * 예:
         * |zScore| > 3 → 이상치 경보 발생
         */
        double last,

        /**
         * 사용자에게 전달할 최종 메시지.
         *
         * 예:
         * "[ALERT] BTCUSDT z-score 3.42 초과"
         *
         * 외부 시스템(텔레그램 등)에 그대로 전달 가능.
         */
        String message
) {}
