# High-Load Final Project

Высоконагруженный микросервис на языке **Go** для потоковой обработки метрик в реальном времени, прогнозирования нагрузки и обнаружения статистических аномалий.
## Архитектура и стек технологий

* **Backend:** Go (стандартная библиотека `net/http`, асинхронная обработка через буферизованные каналы `channels` и пул горутин `goroutines`, профилирование через `net/http/pprof`).
* **Кэширование:** Redis (`redis:7-alpine` с политикой вытеснения памяти `allkeys-lru` и отказоустойчивым in-memory fallback).
* **Контейнеризация и оркестрация:** Docker (multi-stage сборка на базе Alpine Linux, размер образа **30.5 МБ**), Kubernetes (`Deployment`, `Service`, `ConfigMap`, `NGINX Ingress`, `HorizontalPodAutoscaler`).
* **Observability:** Prometheus (`ServiceMonitor`, `PrometheusRule`), Grafana, Alertmanager.

---

## API Эндпоинты

| Метод | Путь | Описание |
| :--- | :--- | :--- |
| `POST` | `/ingest` | Приём JSON-метрик (`{"timestamp": 1734700000, "cpu": 45.2, "rps": 510}`) в асинхронную очередь обработки (возвращает `202 Accepted`). |
| `GET` | `/analyze` | Получение текущей аналитики (`current_rps`, `predicted_rps`, `z_score`, `is_anomaly`, `window_count`, `processed_total`) из кэша Redis или памяти. |
| `GET` | `/metrics` | Экспорт метрик в формате Prometheus (`service_http_requests_total`, `service_http_request_duration_seconds`, `service_anomalies_detected_total`, `service_predicted_rps`). |
| `GET` | `/health` | Проверка жизнеспособности сервиса (`Liveness Probe`). |
| `GET` | `/debug/pprof/` | Профилирование CPU и памяти (`heap`, `goroutine`, `profile`). |

---

## Структура проекта

```text
highload-final-project/
├── main.go               # Исходный код микросервиса и аналитического ядра
├── go.mod / go.sum       # Зависимости модуля Go
├── Dockerfile            # Multi-stage сборка Docker-образа (< 31 МБ)
├── k8s-manifests.yaml    # Манифесты Kubernetes (ConfigMap, Deployment, Service, HPA, Ingress)
├── monitoring.yaml       # Конфигурация ServiceMonitor и правило оповещения HighAnomalyRate
├── loadtest/
│   └── tester.go         # Нагрузочный генератор и валидатор точности алгоритма
└── .gitignore            # Исключения для Git
```

---

## Инструкция по запуску

### 1. Локальный запуск
```bash
go mod download
go run main.go
```
Сервис запустится на порту `:8080` (переменные окружения: `PORT`, `REDIS_ADDR`).

### 2. Сборка Docker-образа и развёртывание в Kubernetes (Minikube)
```bash
docker build -t go-service:v1 .
minikube image load go-service:v1

# Развёртывание Redis с политикой вытеснения памяти allkeys-lru
kubectl create deployment redis-master --image=redis:7-alpine -- redis-server --maxmemory 256mb --maxmemory-policy allkeys-lru
kubectl expose deployment redis-master --port=6379 --target-port=6379

# Применение манифестов сервиса и мониторинга
kubectl apply -f k8s-manifests.yaml
kubectl apply -f monitoring.yaml
```

### 3. Запуск нагрузочного тестирования
```bash
kubectl port-forward svc/go-analytics-svc 8080:80
go run ./loadtest/tester.go
```

---

## Результаты тестирования и оптимизации

* **Пропускная способность в кластере Kubernetes:** **1 898 RPS** (150 000 из 150 000 успешных запросов, 0% потерь).
* **Авто-масштабирование (HPA):** при росте утилизации CPU до **115%/70%** количество реплик автоматически масштабировалось с **2 до 4**.
* **Потребление памяти (`pprof heap`):** **6.89 МБ**, утечки памяти отсутствуют; размер контейнера — **30.5 МБ**.
* **Алертинг:** настроено правило `HighAnomalyRate`, срабатывающее при фиксации $> 5$ аномалий в минуту (`rate(service_anomalies_detected_total[1m]) * 60 > 5`).
