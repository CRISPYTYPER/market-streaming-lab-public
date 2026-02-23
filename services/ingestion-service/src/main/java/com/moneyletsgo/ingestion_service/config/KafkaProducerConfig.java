package com.moneyletsgo.ingestion_service.config;

import com.moneyletsgo.ingestion_service.model.TickEvent;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;

import java.util.HashMap;
import java.util.Map;

/**
 * Kafka Producer 설정 클래스
 *
 * Spring Boot 4부터 Spring JsonSerializer가 deprecated 되었기 때문에
 * Kafka 표준 StringSerializer를 사용하고,
 * JSON 직렬화는 Jackson(ObjectMapper)으로 직접 처리한다.
 */
//@Configuration
// ProducerFactory를 직접 만든 순간, Boot가 yml 값을 자동으로 섞어주지 않는다.
public class KafkaProducerConfig {

    @Bean
    public ProducerFactory<String, String> producerFactory() {
        Map<String, Object> props = new HashMap<>();
        // Kafka는 바이트 배열로 데이터를 전송하기 때문에, 직렬화 설정이 필요하다.
        // 스프링부트 4부터는 “프레임워크 전용 직렬화기 대신, 표준 Kafka Serializer + ObjectMapper 조합을 쓰는 걸 권장”
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);

        /**
         * 실제 KafkaProducer 인스턴스를 만들어주는 구현체.
         * Spring이 내부적으로:
         *
         * - KafkaProducer 객체 생성
         * - 설정 적용
         * - 재사용
         */
        return new DefaultKafkaProducerFactory<>(props);
    }

    @Bean
    public KafkaTemplate<String, String> kafkaTemplate(ProducerFactory<String, String> pf) {
        /**
         * 이게 실제로 우리가 사용하는 객체.
         * ProducerFactory는 내부 구현이고,
         * KafkaTemplate이 실제 API.
         */
        return new KafkaTemplate<>(pf);
    }
}
