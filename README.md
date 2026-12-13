# SigNoz TG Relay v0.1.3

Прототип для SigNoz: webhook → SQLite outbox → Telegram Bot API. Python 3.12, одна реплика, один Uvicorn worker. Не запускайте несколько экземпляров с одним ботом.

## Локальный запуск

```sh
pip install -r requirements.txt
export CONFIG_PATH=config.example.yaml
export TELEGRAM_BOT_TOKEN=...
export WEBHOOK_BEARER_TOKEN=...
export TELEGRAM_PROXY_URL=http://user:password@proxy:3128
# Для локального запуска измените db_path на доступный путь, например ./data/relay.db
uvicorn app.main:app --port 8080
```

Прокси используется только Telegram-клиентом. Пароли с особыми символами URL-encode. Не коммитьте секреты. Команды: /start, /help, /subscribe critical|high|medium|low|warning|all, /unsubscribe LEVEL, /subscriptions, /status, /whoami; для администраторов /users, /block ID, /unblock ID. Пустой allowlist разрешает регистрацию всем, что опасно для конфиденциальных алертов. Укажите admin_user_ids. /subscribe all подписывает на все пять текущих уровней. Неизвестный severity → warning.

## Kubernetes

```sh
docker build -t registry.example/signoz-tg-relay:0.1.4 .
docker push registry.example/signoz-tg-relay:0.1.4
# Создайте Secret telegram-alert-relay в namespace signoz с ключами
# TELEGRAM_BOT_TOKEN, WEBHOOK_BEARER_TOKEN, TELEGRAM_PROXY_URL
helm upgrade --install signoz-tg-relay deploy/helm/signoz-tg-relay -n signoz -f my-values.yaml
```

В my-values.yaml задайте image, config.access.admin_user_ids, при необходимости allowed_user_ids, nodeSelector и imagePullSecrets. Проверьте права записи local-path PVC для UID 10001. PVC сохраняется при helm uninstall. Секрет меняется с перезапуском Pod. Ограничьте сетевой доступ к сервису средствами Cilium/NetworkPolicy; HTTP внутри кластера не шифрует bearer token.

SigNoz: webhook http://signoz-tg-relay.signoz.svc.cluster.local:8080/alerts, Bearer Token из Secret, включить resolved. Формат предполагается стандартный Alertmanager webhook с массивом alerts. Проверить на реальном SigNoz.

```sh
curl -X POST http://localhost:8080/alerts -H "Authorization: Bearer $WEBHOOK_BEARER_TOKEN" -H 'Content-Type: application/json' -d '{"status":"firing","alerts":[{"status":"firing","labels":{"alertname":"Test","severity":"critical"},"annotations":{"summary":"Test notification"}}]}'
```

Сначала подпишитесь через бота. HTTP 200 означает запись очереди, не доставку. Дедупликация по идентичности алерта и статусу на 60 секунд; установите окно меньше repeat_interval SigNoz. Очередь FIFO для каждого пользователя, поэтому проблемное сообщение может задержать следующие. Отписка влияет на новые события, блокировка отменяет ожидающие. Возможны дубликаты после сбоя между отправкой и записью результата. Синхронный sqlite3 выбран для простоты; операции блокируют event loop на время записи. Не масштабировать горизонтально.

## Мониторинг и резервирование

/healthz, /readyz, /metrics. Настройте сбор Prometheus receiver в OTel Collector (аннотации сами по себе не гарантируют сбор). Контролируйте отсутствие метрик, возраст очереди, ошибки доставки, состояние Telegram. Независимый канал оповещения обязателен. Local-path не обеспечивает HA. Резервируйте БД через SQLite online backup API или после остановки приложения; не копируйте только основной файл при активном WAL. Проверяйте восстановление.

## Тесты

```sh
pip install pytest
python -m pytest -q
```

Проверены локальные unit-тесты подписок, fallback severity, дедупликации, блокировки и сохранения очереди. Docker/Helm, реальный SigNoz, Telegram и прокси требуют интеграционной проверки. Перед production проверьте поведение SigNoz при недоступности relay, повторную доставку, 429, рестарт с очередью и восстановление PVC. Это первая версия, не подтверждённая production эксплуатацией.

## Обновление 0.1.2

Используйте прежнее имя Helm-релиза и namespace, прежний Secret и PVC. Схема SQLite не изменена; старые сообщения в очереди отправляются как plain text, новые алерты — HTML. Перед обновлением сделайте SQLite online backup.

В values задайте `config.signoz_url` (например `https://signoz.example.org`), чтобы формировать ссылку на список Triggered Alerts. Без настройки используется внешний адрес ruleSource, если он доступен; localhost скрывается. ID администраторов и allowlist должны быть списками целых чисел. `/start` и `/help` показывают команды согласно роли, `/whoami` показывает ID и роль. Меню Telegram синхронизируется в фоне примерно раз в минуту. Успешные health/readiness/metrics запросы не логируются.

Локальные тесты не заменяют проверку реального Telegram, Helm и Docker.

### Изменения 0.1.2

`/subscribe` и `/unsubscribe` без аргументов показывают кликабельные команды, например `/subscribe_high` и `/unsubscribe_all`. Старый синтаксис сохраняется. Подписки во всех ответах сортируются по LEVELS. Ссылка ведёт на список Triggered Alerts, а не на непроверенный deep link. Схема SQLite и имена ресурсов не изменены.

## Обновление 0.1.3

Log-based alerts: `related_logs` сохраняется как HTML-ссылка с исходными фильтрами и временем; localhost заменяется на `signoz_url`. Длинные HTML-сообщения больше не обрезаются в SQLite. Для каналов без resolved можно указать:

```yaml
config:
  signoz_url: https://signoz.example.org
  receivers_without_resolved:
    - signoz-tg-relay-without-resolved
```

Это только информационная пометка для firing, не фильтр доставки. Схема SQLite не меняется. Используйте тег образа 0.1.3.

## Обновление 0.1.4

Три асинхронных delivery worker, не более одного активного запроса на пользователя. Общий дедлайн sendMessage 15 секунд, отдельный клиент polling/menu, backoff 2–60 секунд с jitter 80–100%, общий лимит старта 20 отправок/с и пауза по retry_after при 429. Уже начатые запросы не отменяются при 429. Меню после успеха обновляется раз в час, после ошибки — раз в минуту. Ответы команд остаются в FIFO.

Миграция SQLite автоматически добавляет nullable sent_at и индекс queue_uid_idx; старые записи сохраняются. Перед обновлением сделайте online backup. Не запускайте две реплики на одной базе. Доставка at-least-once при временных ошибках; потеря ответа после принятия сообщения Telegram может вызвать повтор. Блокировка пользователя не отменяет уже начатый сетевой запрос.

`config.delayed_delivery_threshold_seconds: 300` добавляет к HTML-алертам время ожидания и UTC-время постановки перед отправкой. Исходный текст не изменяется. Метрики заменены без гарантии обратной совместимости:

- relay_webhook_requests_total{result}, relay_alerts_received_total{severity,status}, relay_notifications_queued_total (включает ответы команд)
- relay_queue_pending (включает inflight), relay_queue_inflight, relay_queue_oldest_age_seconds, relay_subscribers
- relay_delivery_attempts_total{result}, relay_delivery_request_duration_seconds, relay_notification_delay_seconds, relay_last_successful_delivery_timestamp_seconds
- relay_telegram_requests_total{method,result}, relay_telegram_api_up{method}

API up — результат последнего запроса метода, не гарантия доступности. Counter/histogram сбрасываются при рестарте. Логи: принятые webhook, состояние очереди раз в 30 секунд, временные ошибки не чаще раза в 30 секунд, постоянные ошибки, успешная доставка после ошибок. Последнее не означает полного восстановления прокси.

Тесты: `PYTHONPATH=. python -m pytest -q`; сравнительный тест: `PYTHONPATH=. python benchmarks/relay_benchmark.py`. Виртуальное время, одинаковый seed, MockTransport, все сообщения поступают одновременно. Таймауты инъецируются, отдельный тест проверяет реальный механизм дедлайна. Результаты в benchmarks/results-*.jsonl. Docker, Helm и реальный прокси не проверены.
