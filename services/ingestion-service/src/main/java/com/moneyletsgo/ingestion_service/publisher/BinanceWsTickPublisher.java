package com.moneyletsgo.ingestion_service.publisher;

import com.moneyletsgo.common.event.TickEvent;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import jakarta.annotation.PostConstruct;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;
import org.springframework.web.reactive.socket.WebSocketMessage;
import org.springframework.web.reactive.socket.client.ReactorNettyWebSocketClient;
import reactor.core.publisher.Mono;
import reactor.util.retry.Retry;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import java.net.URI;
import java.time.Duration;
import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;


/**
 * Binance WebSocket으로부터 실시간 시장 데이터를 받아 Kafka로 publish하는 컴포넌트
 *
 * 동작 흐름
 * Binance WebSocket
 *      ↓
 * ReactorNettyWebSocketClient
 *      ↓
 * JSON 메시지 수신
 *      ↓
 * ObjectMapper 파싱
 *      ↓
 * TickEvent 생성
 *      ↓
 * Kafka publish (md.ticks.v1)
 */
@ConditionalOnProperty(name = "market.source", havingValue = "binance")
@Component
public class BinanceWsTickPublisher {

    // Kafka로 publish할 topic
    private static final String TOPIC = "md.ticks.v1";
    // 거래소 이름
    private static final String EXCHANGE = "binance";

    // WebSocket 서버(Binance)에 연결하는 클라이언트
    private final ReactorNettyWebSocketClient client = new ReactorNettyWebSocketClient();
    // Kafka producer helper
    private final KafkaTemplate<String, String> kafkaTemplate;
    // JSON 파싱용 Jackson ObjectMapper
    private final ObjectMapper om;

    // WebSocket URL (application.yml에서 주입)
    private final String wsUrl;
    // 심볼 (예: BTCUSDT) → Kafka key로 사용
    private final String symbolUpper; // Kafka key로 쓰기 편하게
    // 최근 trade price 저장
    // bookTicker 이벤트에는 last price가 없기 때문에 aggTrade 이벤트에서 받은 값을 보관
    private final AtomicReference<Double> lastTradePrice = new AtomicReference<>(null);
    // 최근 trade event 시각 저장 (optional, 필요하면 사용)
    private final AtomicReference<Instant> lastTradeEventTime = new AtomicReference<>(null);

    // metrics (Prometheus/Grafana용)
    private final Counter wsConnected;
    private final Counter wsConnectAttempts;
    private final Counter wsErrors; // WS execute/receive 쪽 에러
    private final Counter parseErrors; // JSON 파싱 에러
    private final Counter ticksReceived;
    private final Counter ticksPublished;
    private final Counter kafkaPublishErrors; // Kafka send 실패

    public BinanceWsTickPublisher(
            KafkaTemplate<String, String> kafkaTemplate,
            ObjectMapper om,
            MeterRegistry registry, // Micrometer의 메트릭(metric)을 등록하는 중앙 객체
            @Value("${market.ws.url}") String wsUrl,
            @Value("${market.symbol}") String symbolLower
    ) {
        this.kafkaTemplate = kafkaTemplate;
        this.om = om;
        this.wsUrl = wsUrl;

        // Kafka key로 쓰기 위해 심볼을 대문자로 변환
        this.symbolUpper = symbolLower.toUpperCase();

        // Micrometer metrics 등록
        this.wsConnected = Counter.builder("ws_connected_total")
                .tag("exchange", EXCHANGE)
                .register(registry);
        this.wsConnectAttempts = Counter.builder("ws_connect_attempts_total")
                .tag("exchange", EXCHANGE)
                .register(registry);
        this.wsErrors = Counter.builder("ws_errors_total")
                .tag("exchange", EXCHANGE)
                .register(registry);
        this.parseErrors = Counter.builder("parse_errors_total")
                .tag("exchange", EXCHANGE)
                .register(registry);
        this.ticksReceived = Counter.builder("ws_messages_received_total")
                .tag("exchange", EXCHANGE)
                .register(registry);
        this.ticksPublished = Counter.builder("ingestion_ticks_published_total")
                .tag("exchange", EXCHANGE)
                .tag("topic", TOPIC)
                .register(registry);
        this.kafkaPublishErrors = Counter.builder("kafka_publish_errors_total")
                .tag("exchange", EXCHANGE)
                .tag("topic", TOPIC)
                .register(registry);
    }

    /**
     * Spring Bean 초기화 이후 자동 실행
     *
     * WebSocket 연결 루프 시작
     */
    @PostConstruct
    public void start() {
        connectLoop().subscribe();
    }

    /**
     * WebSocket 연결 + 자동 재연결 로직
     */
    private Mono<Void> connectLoop() {
        return Mono.defer(() -> {
            // 웹소켓 연결 시도 카운트 증가
            wsConnectAttempts.increment();

            // Binance WebSocket 서버에 연결
            return client.execute(URI.create(wsUrl), session -> {
                // 연결 성공
                wsConnected.increment();

                // 서버로부터 메시지 수신 stream
                return session.receive()
                        .map(WebSocketMessage::getPayloadAsText) // WebSocket 메시지 -> String
                        .doOnNext(s -> ticksReceived.increment()) // 메시지 수신 metrics
                        .flatMap(this::handleMessage) // 메시지 처리
                        .then(); // stream 종료

            });
        })      // 오류 발생 시 자동 재연결
                .retryWhen(
                        Retry.backoff(Long.MAX_VALUE, Duration.ofSeconds(1))
                                .maxBackoff(Duration.ofSeconds(30)) // 최대 backoff
                                .jitter(0.2)
                                // 재시도(재연결) 직전에 "WS 에러" 카운트
                                .doBeforeRetry(sig -> wsErrors.increment())
                );
    }

    /**
     * WebSocket 메시지 처리
     *
     * rawJSON -> TickEvent -> Kafka publish
     */
    private Mono<Void> handleMessage(String raw) {

        try {
            // JSON 문자열 파싱
            JsonNode root = om.readTree(raw);

            /**
             * Binance combined stream 구조
             *
             * {
             *   "stream": "btcusdt@bookTicker",
             *   "data": {...}
             * }
             *
             * data 필드 안에 실제 이벤트가 있음
             */
            String stream = root.has("stream") ? root.get("stream").asString() : "";
            JsonNode data = root.has("data") ? root.get("data") : root;

            // 1) aggTrade: last price + event time 업데이트
            if (stream.endsWith("@aggTrade")) {
                // last trade price
                if (data.has("p")) {
                    lastTradePrice.set(data.get("p").asDouble());
                }
                // event time(optional)
                if (data.has("E")) {
                    lastTradeEventTime.set(Instant.ofEpochMilli(data.get("E").asLong()));
                }
                return Mono.empty();
            }

            // 2) bookTicker: bid/ask 받고 TickEvent 만들어 Kafka publish
            if (stream.endsWith("@bookTicker")) {
                if (!data.has("b") || !data.has("a")) return Mono.empty();

                double bid = data.get("b").asDouble();
                double ask = data.get("a").asDouble();

                Double last = lastTradePrice.get();
                if (last == null) {
                    // last price가 아직 없으면 bid/ask 중간값으로 임시 생성
                    last = (bid + ask) / 2.0;
                }

                // TODO: 엄밀하게 얘기하면 eventTime은 bookTicker 이벤트의 E 필드(이벤트 생성 시각)를 써야 하지만, Binance는 bookTicker에는 E 필드를 안보내줌.
                // TODO: 일단은 aggTrade 이벤트에서 받은 시각이 있으면 그걸 쓰고, 없으면 지금 시각으로 하자. 나중에 조치 필요.
                Instant eventTime = lastTradeEventTime.get(); // aggTrade 이벤트에서 받은 시각이 있으면 사용
                if (eventTime == null) {
                    eventTime = Instant.now(); // 없으면 지금 시각
                }

                Instant ingestedAt = Instant.now();

                TickEvent event = new TickEvent(
                        1, // version
                        UUID.randomUUID().toString(), // event id
                        "TICK",
                        EXCHANGE,
                        symbolUpper,
                        eventTime, // TODO: 실제 시장 기준 시각으로 바꿔야함.
                        ingestedAt, // 우리 시스템 수신 시간
                        bid,
                        ask,
                        last
                );


                // JSON 직렬화
                String json = om.writeValueAsString(event);

                // Kafka로 publish
                kafkaTemplate.send(TOPIC, symbolUpper, json)
                        .whenComplete((res, ex) -> {
                            if (ex == null) ticksPublished.increment();
                            else kafkaPublishErrors.increment();
                        });
                
                return Mono.empty();
            }
            return Mono.empty();
        } catch (Exception e) {
            // 파싱 오류 등 발생 시 metrics 증가
            parseErrors.increment();
            return Mono.empty();
        }
    }
}
