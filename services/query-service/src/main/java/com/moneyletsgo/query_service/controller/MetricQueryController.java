package com.moneyletsgo.query_service.controller;

import com.moneyletsgo.query_service.entity.MetricEntity;
import com.moneyletsgo.query_service.service.MetricQueryService;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.time.Instant;
import java.util.List;

@RestController
@RequestMapping("/api/metrics")
public class MetricQueryController {

    private final MetricQueryService metricQueryService;

    public MetricQueryController(MetricQueryService metricQueryService) {
        this.metricQueryService = metricQueryService;
    }

    /**
     * 최근 metric 조회
     *
     * 예:
     * GET /api/metrics/latest?symbol=BTCUSDT
     */
    @GetMapping("/latest")
    public MetricEntity latest(@RequestParam String symbol) {
        return metricQueryService.latest(symbol);
    }

    /**
     * 구간 metric 조회
     *
     * 예:
     * GET /api/metrics/range?symbol=BTCUSDT&from=2026-03-06T00:00:00Z&to=2026-03-06T01:00:00Z&limit=100
     */
    @GetMapping("/range")
    public List<MetricEntity> range(
            @RequestParam String symbol,
            @RequestParam Instant from,
            @RequestParam Instant to,
            @RequestParam(defaultValue = "100") int limit
            ) {
        return metricQueryService.range(symbol, from, to, limit);
    }
}
