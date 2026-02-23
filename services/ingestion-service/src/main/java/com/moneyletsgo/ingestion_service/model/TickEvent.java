package com.moneyletsgo.ingestion_service.model;

import java.time.Instant;

/**
 * TickEvent
 *
 * 우리 시스템에서 "시장 데이터(TICK)"를 표현하는 표준 이벤트 모델.
 *
 * ✔ 목적
 * - 거래소마다 다른 JSON 구조를 "공통 포맷"으로 정규화(normalize)
 * - Kafka를 통해 analytics-service, alert-service 등으로 전달
 * - 나중에 실거래/리플레이/로그 분석까지 확장 가능
 *
 * ✔ 설계 철학
 * - 이벤트 기반 아키텍처에서 "이벤트 스키마"는 계약(Contract)이다.
 * - 스키마가 명확해야 서비스 간 결합도가 낮아진다.
 */
public record TickEvent (
        /**
         * 스키마 버전.
         *
         * 왜 필요한가?
         * - 이벤트 구조가 변경될 수 있기 때문.
         * - 나중에 필드가 추가되거나 변경되더라도
         *   consumer가 버전 기반 분기 처리를 할 수 있음.
         *
         * 실무에서 매우 중요 (스키마 진화 문제 대응)
         */
        int schemaVersion,

        /**
         * 이벤트 고유 ID (UUID)
         *
         * 왜 필요한가?
         * - 중복 메시지 감지
         * - 추적(trace)
         * - 알림과 메트릭 간 상관관계 연결
         */
        String eventId,

        /**
         * 이벤트 타입.
         *
         * 예: TICK / ORDERBOOK / TRADE 등
         *
         * 지금은 TICK만 쓰지만,
         * 같은 토픽에 여러 이벤트 타입을 넣는 경우 대비.
         */
        String type,

        /**
         * 데이터 출처.
         *
         * 예: BINANCE / BYBIT / FAKE
         *
         * 멀티 거래소 시스템에서 매우 중요.
         * 나중에 exchange 간 스프레드 계산에 사용.
         */
        String source,

        /**
         * 심볼.
         *
         * 예: BTCUSDT
         *
         * Kafka 파티션 키로 사용 가능.
         * → 같은 심볼은 같은 파티션으로 가게 할 수 있음.
         */
        String symbol,

        /**
         * 거래소가 생성한 실제 이벤트 시간.
         *
         * "시장 시점" 기준 시간.
         *
         * 분석 지표 계산 시 기준이 됨.
         */
        Instant eventTime,

        /**
         * 우리 ingestion-service가 이 이벤트를 수신한 시간.
         *
         * eventTime과 비교하면
         * → 네트워크 지연
         * → 처리 지연
         * 등을 계산 가능.
         *
         * 관측(Observability) 관점에서 매우 중요.
         */
        Instant ingestedAt,

        /**
         * 최우선 매수 가격 (best bid)
         * 지금 당장 팔면 받을 수 있는 가격
         */
        double bid,

        /**
         * 최우선 매도 가격 (best ask)
         * 지금 당장 사면 내야 하는 가격
         */
        double ask,

        /**
         * 마지막 체결 가격 (last trade price)
         *
         * 지표 계산에 가장 많이 쓰임.
         */
        double last

){}
