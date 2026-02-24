package com.moneyletsgo.alert_service.service;

import com.moneyletsgo.alert_service.entity.AlertLogEntity;
import com.moneyletsgo.alert_service.model.AlertRequest;
import com.moneyletsgo.alert_service.notifier.Notifier;
import com.moneyletsgo.alert_service.repository.AlertLogRepository;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.stereotype.Service;

@Service
public class AlertService {
    private final AlertLogRepository repo;
    private final Notifier notifier;

    private final Counter sent;
    private final Counter failed;

    public AlertService(AlertLogRepository repo, Notifier notifier, MeterRegistry registry) {
        this.repo = repo;
        this.notifier = notifier;

        this.sent = Counter.builder("alert_sent_total")
                .tag("channel", notifier.channel())
                .register(registry);

        this.failed = Counter.builder("alert_failed_total")
                .tag("channel", notifier.channel())
                .register(registry);
    }

    public void send(AlertRequest req) {

        boolean exists = repo.existsByMetricEventIdAndChannel(
                req.metricEventId(), notifier.channel()
        );

        if (exists) {
            return;
        }

        try {
            notifier.send(req.message());
            repo.save(new AlertLogEntity(
                req.metricEventId(), req.symbol(), req.eventTime(),
                notifier.channel(), "SENT", req.message()
            ));
            // 이미 기록이 있으면 멱등 처리: 그냥 넘어감
            sent.increment();
        } catch (Exception e) {
            try {
                repo.save(new AlertLogEntity(
                        req.metricEventId(), req.symbol(), req.eventTime(),
                        notifier.channel(), "FAILED", req.message()
                ));
            } catch (DataIntegrityViolationException dup) {
                // 이미 FAILED가 기록됐거나, 이미 어떤 상태로든 기록이 있으면 넘어감
            }
            failed.increment();
            throw e;
        }
    }
}
