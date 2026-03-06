package com.moneyletsgo.query_service.service;

import com.moneyletsgo.query_service.entity.MetricEntity;
import com.moneyletsgo.query_service.repository.MetricQueryRepository;
import org.springframework.cache.annotation.Cacheable;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Sort;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.util.List;
import java.util.NoSuchElementException;

@Service
public class MetricQueryService {

    private final MetricQueryRepository repo;

    public MetricQueryService(MetricQueryRepository repo) {
        this.repo = repo;
    }

    @Cacheable(cacheNames = "latestMetrics", key = "#symbol")
    public MetricEntity latest(String symbol) {
        return repo.findTopBySymbolOrderByEventTimeDesc(symbol)
                .orElseThrow(() -> new NoSuchElementException("No metric for symbol= " + symbol));
    }

    public List<MetricEntity> range(String symbol, Instant from, Instant to, int limit) {
        return repo.findRange(symbol, from, to, PageRequest.of(0, limit, Sort.by("eventTime").ascending())).getContent();
    }

}
