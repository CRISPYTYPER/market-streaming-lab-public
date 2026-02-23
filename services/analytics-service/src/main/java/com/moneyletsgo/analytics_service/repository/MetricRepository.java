package com.moneyletsgo.analytics_service.repository;

import com.moneyletsgo.analytics_service.entity.MetricEntity;
import org.springframework.data.jpa.repository.JpaRepository;

public interface MetricRepository extends JpaRepository<MetricEntity, Long> {
}
