package com.platform.collector.kafka;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class JacksonConfig {

    @Bean
    public ObjectMapper objectMapper() {
        // Instant를 epoch 숫자가 아니라 ISO-8601 UTC 문자열("...Z")로 직렬화한다 —
        // 절대 규칙 3, 타임스탬프를 명시적으로 다룬다는 것을 페이로드에서도 드러낸다.
        return new ObjectMapper()
                .registerModule(new JavaTimeModule())
                .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);
    }
}
