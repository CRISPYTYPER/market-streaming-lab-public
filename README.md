# 🚀 Real-Time Market Streaming Platform

> 실시간 멀티 거래소 마켓 데이터를 수집하고,
> 이벤트 기반으로 분석·감지·알림까지 수행하는 **분산 스트리밍 시스템**

---

## 📌 프로젝트 소개

이 프로젝트는 단순한 트레이딩 봇이 아닙니다.

여러 거래소의 실시간 가격 데이터를 수집하여
가격 차이(Spread) 및 이상 움직임(Anomaly)을 탐지하고,
이를 이벤트 기반으로 처리하는 **실시간 마켓 모니터링 플랫폼**입니다.

### 🎯 목표

이 프로젝트의 핵심 목적은 다음과 같습니다:

* 실시간 데이터 스트리밍 시스템 설계
* Kafka 기반 이벤트 드리븐 아키텍처 구현
* 마이크로서비스 구조 설계 및 운영
* Kubernetes 기반 배포 및 확장 경험
* CI/CD 자동화 구축
* 대용량 트래픽 처리 및 관측(Observability)

> ❗ 수익 창출이 목적이 아니라,
> 실무 수준의 시스템 설계 및 운영 역량을 증명하는 것이 목적입니다.

---

## 🏗 전체 아키텍처 개요

```
Exchange WS
     ↓
ingestion-service
     ↓ (Kafka: md.ticks.v1)
analytics-service
     ↓ (Kafka: an.metrics.v1)
alert-service
     ↓
query-service (API)
     ↓
Grafana Dashboard
```

### 서비스 구성

* **ingestion-service**

    * 거래소 WebSocket 연결
    * 실시간 시세 수집
    * Kafka 이벤트 발행

* **analytics-service**

    * Kafka 이벤트 소비
    * Spread 및 Anomaly 계산
    * 지표 저장 및 이벤트 재발행

* **alert-service**

    * 조건 기반 알림 트리거
    * 외부 채널(예: Telegram) 연동

* **query-service**

    * 지표 및 알림 조회 API
    * Redis 기반 캐시 최적화

---

## 🧠 이 프로젝트가 만드는 것

이 시스템은 다음과 같은 동작을 수행합니다:

* 여러 거래소의 가격을 실시간 수집
* 거래소 간 가격 차이 계산
* 갑작스러운 가격 변동 감지
* 조건 충족 시 자동 알림 발송
* 과거 지표 조회 및 시각화

> 즉, 트레이딩 실행 시스템이 아닌
> "실시간 시장 관제 및 이벤트 처리 플랫폼"입니다.

---

## 🛠 기술 스택

### Language & Framework

* Java 21 (LTS)
* Spring Boot 4.x
* Gradle

### Messaging & Streaming

* Apache Kafka

### Database

* PostgreSQL
* Redis

### Infrastructure

* Docker / Docker Compose
* Kubernetes (kind)
* GitHub Actions (CI/CD)

### Observability

* Prometheus
* Grafana
* Spring Actuator

### Load Testing

* k6

---

## 📦 Kafka Topic 설계

| Topic           | 설명         |
| --------------- | ---------- |
| `md.ticks.v1`   | 실시간 가격 이벤트 |
| `an.metrics.v1` | 분석 결과 이벤트  |
| `an.alerts.v1`  | 알림 이벤트     |
| `dlq.*`         | 실패 이벤트 저장  |

* Partition Key: `symbol`
* 이벤트는 idempotent 설계
* DLQ 및 재처리 전략 포함

---

## 📊 관측 (Observability)

Grafana Dashboard를 통해 다음을 모니터링합니다:

* 수집 처리량 (msg/s)
* Consumer Lag
* 처리 지연 시간
* 알림 성공/실패율
* API p95 latency
* Cache hit ratio

---

## 🧪 대용량 테스트 전략

* 이벤트 리플레이를 통한 트래픽 인위 증가
* Analytics 서비스 replica 증가 실험
* HPA 기반 자동 확장 확인
* 부하 전/후 성능 비교 리포트 작성

---

## 🚀 개발 로드맵

### Phase 1

* 인프라 세팅 (Kafka, Postgres, Redis, Prometheus, Grafana)
* ingestion-service 구현

### Phase 2

* analytics-service 구현
* 지표 계산 및 DB 적재

### Phase 3

* alert-service 구현
* 알림 파이프라인 구축

### Phase 4

* query-service + 캐시 적용
* 부하 테스트

### Phase 5

* Kubernetes 배포
* CI/CD 자동화
* HPA 및 스케일 테스트

---

## 📁 프로젝트 구조

```
services/
  ingestion-service/
  analytics-service/
  alert-service/
  query-service/

infra/
  docker-compose/
  k8s/
  prometheus/
  grafana/

libs/
  common/

docs/
  architecture.md
  kafka-topics.md
  observability.md
  loadtest-report.md
```

---

## 🔮 확장 계획 (Future Work)

* execution-service 추가 (실거래 확장 가능 구조)
* Schema Registry 도입
* OpenTelemetry 기반 분산 트레이싱
* Lag 기반 Auto Scaling
* 멀티 거래소 확장

---

## 📚 학습 목표

이 프로젝트를 통해 다음을 학습하고자 합니다:

* 이벤트 기반 아키텍처 설계
* 분산 시스템 상태 관리
* 장애 대응 및 재처리 전략
* 실시간 스트리밍 데이터 처리
* 클라우드 네이티브 운영 경험

---

## ⚠️ Disclaimer

본 프로젝트는 학습 및 시스템 설계 역량 강화를 위한 목적이며,
실제 투자 및 금융 의사결정을 위한 시스템이 아닙니다.

---

## 👨‍💻 Author

Jinsoo
Backend / Distributed Systems / Streaming Architecture
