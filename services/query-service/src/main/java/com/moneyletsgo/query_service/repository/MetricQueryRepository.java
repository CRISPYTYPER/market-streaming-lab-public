package com.moneyletsgo.query_service.repository;

import com.moneyletsgo.common.event.MetricEvent;
import com.moneyletsgo.query_service.entity.MetricEntity;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;

import java.time.Instant;
import java.util.Optional;

public interface MetricQueryRepository extends JpaRepository<MetricEntity, Long> {
    Optional<MetricEntity> findTopBySymbolOrderByEventTimeDesc(String symbol);

    @Query("select m from MetricEntity m where m.symbol = :symbol and m.eventTime between :from and :to")
    Page<MetricEntity> findRange(String symbol, Instant from, Instant to, Pageable pageable);
}
