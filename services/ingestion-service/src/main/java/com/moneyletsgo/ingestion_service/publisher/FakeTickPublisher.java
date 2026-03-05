package com.moneyletsgo.ingestion_service.publisher;

import com.moneyletsgo.common.event.TickEvent;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import tools.jackson.databind.ObjectMapper;

import java.time.Instant;
import java.util.UUID;


/**
 * FakeTickPublisher
 *
 * ✔ 목적
 * - 실제 거래소 API 대신, 랜덤한 TICK 이벤트를 생성하여 Kafka로 발행하는 컴포넌트.
 * - 개발 초기 단계에서 시스템 전체의 데이터 흐름을 테스트하기 위해 사용.
 *
 * ✔ 주요 기능
 * - 1초마다 랜덤한 가격으로 TICK 이벤트 생성
 * - Kafka 토픽 "md.ticks.v1"에 JSON 형태로 발행
 * - 발행된 TICK 수를 Micrometer Counter로 측정
 *
 * ✔ 설계 철학
 * - 실제 거래소 API와 유사한 이벤트 구조를 유지하여, 나중에 실거래 API로 쉽게 교체 가능하도록 설계.
 * - 메트릭을 통해 발행된 이벤트 수를 모니터링하여, 시스템의 데이터 흐름을 가시화.
 */
@ConditionalOnProperty(name = "market.source", havingValue = "fake") // application.yml에서 market.source가 fake로 설정된 경우에만 활성화
@EnableScheduling
@Component
public class FakeTickPublisher {

    private static final String TOPIC = "md.ticks.v1";
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper;
    // 초당 발행량을 확인하기 위한 카운터. 실제 운영에서는 Grafana 대시보드에서 이 메트릭을 시각화할 수 있다.
    private final Counter tickPublished; // MeterRegistry에 “등록(register)”되어야 하는 객체

    public FakeTickPublisher(
            KafkaTemplate<String, String> kafkaTemplate,
            ObjectMapper objectMapper,
            MeterRegistry registry
    ) {
        this.kafkaTemplate = kafkaTemplate;
        this.objectMapper = objectMapper;

        this.tickPublished = Counter.builder("ingestion_ticks_published_total")
                .description("Total published ticks")
                .register(registry);
    }

    @Scheduled(fixedRate = 1000) // 1초마다 실행
    public void publish() throws Exception {

        String symbol = "BTCUSDT";
        double base = 100_000.0;
        double jitter = (Math.random() - 0.5) * 50;

        double last = base + jitter;
        double bid = last - 0.1;
        double ask = last + 0.1;

        TickEvent event = new TickEvent(
                1,
                UUID.randomUUID().toString(),
                "TICK",
                "FAKE",
                symbol,
                Instant.now(),
                Instant.now(),
                bid,
                ask,
                last
        );

        String json = objectMapper.writeValueAsString(event);

        kafkaTemplate.send(TOPIC, symbol, json);

        tickPublished.increment();
    }

}
