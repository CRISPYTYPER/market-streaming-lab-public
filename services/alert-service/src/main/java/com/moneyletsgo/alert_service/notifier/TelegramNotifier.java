package com.moneyletsgo.alert_service.notifier;

import io.github.resilience4j.circuitbreaker.annotation.CircuitBreaker;
import io.github.resilience4j.retry.annotation.Retry;
import io.micrometer.common.util.StringUtils;
import io.netty.channel.ChannelOption;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.client.reactive.ReactorClientHttpConnector;
import org.springframework.stereotype.Component;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.netty.http.client.HttpClient;

import java.time.Duration;

/**
 * TelegramNotifier
 *
 * Telegram Bot API를 활용하여 알림 메시지를 전송하는 Notifier 구현체.
 *
 * ✔ 목적
 * - Telegram을 통한 실시간 알림 전송 기능 제공
 * - Resilience4j의 Circuit Breaker와 Retry 메커니즘을 적용하여
 *   외부 API 호출의 안정성 확보
 *
 * ✔ 설계 철학
 * - 단일 책임 원칙(SRP): 오직 "Telegram으로 메시지 전송"에만 집중
 * - 구성 가능성: Bot Token과 Chat ID는 외부 설정으로 주입받아 유연하게 조정 가능
 * - 명확한 채널 식별: channel() 메서드를 통해 이 Notifier가 Telegram용임을 명확히 표현
 *
 * ✔ 위치
 * - alert-service 내부에서 Notifier 인터페이스를 구현하는 여러 알림 채널 중 하나로 활용
 */
@Component
public class TelegramNotifier implements Notifier {

    private static final Logger log = LoggerFactory.getLogger(TelegramNotifier.class);

    private final WebClient webClient;
    private final String token;
    private final String chatId;

    public TelegramNotifier(
            WebClient.Builder builder,
            @Value("${telegram.bot-token}") String token,
            @Value("${telegram.chat-id}") String chatId
    ) {

        HttpClient httpClient = HttpClient.create()
                .option(ChannelOption.CONNECT_TIMEOUT_MILLIS, 10_000) // TCP 연결 타임아웃 10초
                .responseTimeout(Duration.ofSeconds(20)); // 전체 응답 타임아웃 20초 (연결 + 데이터 수신)

        this.webClient = builder
                .clientConnector(new ReactorClientHttpConnector(httpClient))
                .baseUrl("https://api.telegram.org") // 모든 요청은 이 베이스 URL을 기준으로
                .build();
        this.token = token;
        this.chatId = chatId;

        log.info("TelegramNotifier initialized. chatId={}", chatId);
    }

    @Override
    public String channel() {
        return "TELEGRAM";
    }

    @Override
    @Retry(name = "telegram")
    @CircuitBreaker(name = "telegram")
    public void send(String message) {

        log.info("[{}] send() called. message={}", channel(), message);

        if (StringUtils.isEmpty(token) || StringUtils.isEmpty(chatId)) {
            log.error("[{}] token or chatId is empty", channel());
            throw new IllegalStateException("Telegram env not set (TELEGRAM_BOT_TOKEN / TELEGRAM_CHAT_ID)");
        }

        try {
            String response = webClient.post()
                    .uri(uriBuilder -> uriBuilder
                            .path("/bot{token}/sendMessage")
                            .queryParam("chat_id", chatId)
                            .queryParam("text", message)
                            .build(token))
                    .retrieve()
                    .onStatus(
                            status -> !status.is2xxSuccessful(),
                            clientResponse -> {
                                log.error("[{}] HTTP error status={}", channel(), clientResponse.statusCode());
                                return clientResponse.bodyToMono(String.class)
                                        .map(body -> new RuntimeException("Telegram API error: " + body));
                            }
                    )
                    .bodyToMono(String.class)
                    .doOnNext(body -> log.info("[{}] Response body={}", channel(), body))
                    .doOnError(error -> log.error("[{}] Error during API call", channel(), error))
                    .block(); // TODO : 진짜 WebFlux 기반으로 가려면 Mono<Void> 반환하게 바꿔야 함. 일단은 간단히 구현하기 위해 block()으로 동기 처리
            log.info("[{}] Successfully sent. Response={}", channel(),response);
        } catch (Exception e) {
            log.error("[{}] Exception thrown while sending", channel(), e);
            throw e;
        }
    }
}
