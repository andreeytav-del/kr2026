# Паттерн адаптивного контроля MPI-трафика

Прототип архитектурного паттерна защиты вычислительных ресурсов
суперкомпьютера от угроз интенсивного межпроцессорного обмена.

## Состав

- `mpi_probe/` — библиотека-зонд (измерение метрик, ограничитель)
- `mpi-agent/` — sidecar-агент (Prometheus-метрики, файл политики)
- `controller/` — контроллер политики (базовая линия, score, автомат состояний)
- `bench/` — приложение нагрузки (режимы `normal`, `burst`)
- `deploy/` — манифесты Kubernetes
- `tests/` — модульные тесты

## Запуск на стенде

    docker compose up -d --build
    curl http://localhost:9090/-/ready
    docker compose logs -f controller

## Запуск в Kubernetes

    kubectl apply -f deploy/rbac.yaml
    kubectl apply -f deploy/mpi-job.yaml

## Метрики

`mpi_msg_rate`, `mpi_call_duration_ms`, `mpi_pending_sends`,
`mpi_throttle_delay_seconds`, `mpi_applied_rate_limit`

## Выполнил
Ткаченко А.В.
КВ-24-07 
