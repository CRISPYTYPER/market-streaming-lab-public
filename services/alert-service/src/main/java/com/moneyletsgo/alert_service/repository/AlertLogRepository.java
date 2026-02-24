package com.moneyletsgo.alert_service.repository;

import com.moneyletsgo.alert_service.entity.AlertLogEntity;
import org.springframework.data.jpa.repository.JpaRepository;

public interface AlertLogRepository extends JpaRepository<AlertLogEntity, Long> {
    boolean existsByMetricEventIdAndChannel(String metricEventId, String channel);
}
