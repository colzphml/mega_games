# MEGA Games Bot

Go-микросервисы для цепочки Discord -> Kafka -> обработка -> Telegram.

## Сервисы

### Приложение

- `discord-kafka-listener` — читает Discord-канал, пишет ID сообщений в Kafka.
- `discord-kafka-processor` — разбирает сообщения на week/game события, пингует Discord API для healthcheck.
- `schedule-sync` — загружает расписание NeonSportz и подтверждает пары недели.
- `discord-kafka-week-formatter` — прежний форматтер в профиле `legacy-week`.
- `discord-kafka-game-image` — генерирует/забирает recap-картинки, кладет в MinIO.
- `discord-kafka-telegram-week-sender` — собирает и отправляет пост после подтверждения расписания.
- `discord-kafka-telegram-game-sender` — отправляет game-картинки в Telegram.
- `admin-panel` — статусы и админ-интерфейс (`:8002`). Закрыт HTTP Basic Auth
  через `ADMIN_USER`/`ADMIN_PASSWORD` (см. `.env.example`); пустой `ADMIN_PASSWORD`
  (значение по умолчанию) отключает проверку — годится только для локальной
  разработки, для хоста, доступного не только с localhost, пароль обязателен.
- `autoheal` — перезапуск unhealthy контейнеров.

### Инфраструктура

- `kafka` — брокер сообщений, Apache Kafka в режиме KRaft (без Zookeeper;
  порт `9092` только внутри `megagames-net`, наружу не публикуется).
- `kafka-init` — служебный контейнер, создаёт топики через `kafka-topics.sh` при старте.
- `postgres` — статусы обработки (порт `5432` только внутри `megagames-net`).
- `minio` — файлы картинок, S3-совместимое хранилище (`:9000`; консоль на
  `9001` наружу не публикуется).

Без профиля `monitoring` наружу (на хост) публикуются только `8002` (admin-panel)
и `9000` (MinIO API). Всё остальное доступно лишь внутри docker-сети
`megagames-net`. С профилем `monitoring` добавляется ещё `3000` (Grafana) —
см. ниже.

### Опциональный профиль `monitoring`

По умолчанию выключен: на слабых хостах (Raspberry Pi) связка съедала ~210 МБ RAM
и заметную долю CPU, а логи и так доступны через `docker compose logs`.

- `loki` — агрегация логов (`:3100`).
- `promtail` — сбор логов контейнеров и отправка в Loki.
- `grafana` — дашборды (`:3000`).

```bash
COMPOSE_PROFILES=monitoring docker compose up -d
```

## Data Flow

```
Discord → discord-kafka-listener → KAFKA_INPUT_TOPIC → discord-kafka-processor
  ├─→ KAFKA_WEEK_TOPIC → schedule-sync ← NeonSportz
  │  ↑                      │
  │  │                      └─→ KAFKA_SCHEDULE_CONFIRMED_TOPIC
  │  │                                     │
  │  └── повторная сверка ── discord-kafka-telegram-week-sender → Telegram
  └─→ KAFKA_GAME_TOPIC → discord-kafka-game-image → KAFKA_GAME_IMAGE_TOPIC
                                                           │
                                Telegram ← discord-kafka-telegram-game-sender
```

`schedule-sync` обновляет снимок сезона при запуске и каждые `SCHEDULE_SYNC_INTERVAL`.
При ошибке сверки сервис повторяет запрос через `SCHEDULE_RETRY_INTERVAL`.
Загрузка снимка без события недели не запускает публикацию.
Отправитель берёт имена из `teams` и требует подтверждение не старше `SCHEDULE_CONFIRMATION_MAX_AGE`.
Если срок истёк, отправитель запрашивает повторную сверку через `KAFKA_WEEK_TOPIC`.

Админ-панель продолжает показывать статусы старых таблиц `week_message_status` и `telegram_week_status`.
Импорт CSV остаётся доступен.
Для нового потока проверяйте логи `schedule-sync` и `discord-kafka-telegram-week-sender`.
Postgres хранит новые запросы в `neon_schedule_requests`, подтверждения в `neon_schedule_outbox` и публикации в `telegram_week_publications`.
Историю полных снимков хранит `neon_schedule_snapshots`.

## Release Workflow (v5.0.0+)

`TAG` обязателен везде ниже: ни в `docker-compose.yml`, ни в `release.sh`,
`deploy.sh`, `publish.sh`, `install.sh` дефолта нет — без переменной команды
падают с понятной ошибкой вместо того, чтобы молча откатить прод на старый
образ (так уже случалось, см. `AGENTS.md` → «Антипаттерны»).

### 1) Публикация образов через GitHub Actions

Workflow `.github/workflows/publish-images.yml` собирает и пушит multi-arch образы в GHCR:

- платформы: `linux/amd64`, `linux/arm64`
- registry: `ghcr.io/<owner>/mega_games/<service>`
- триггеры: `push` в `main`, `master`, `release-*`, git tags `v*`, `workflow_dispatch`

Предпочтительный релизный сценарий:

```bash
TAG=5.0.0 ./scripts/release.sh
```

Ручной эквивалент:

```bash
git tag -a v5.0.0 -m "Release 5.0.0"
git push origin v5.0.0
```

Для релизного тега workflow публикует как минимум теги `v5.0.0`, `5.0.0` и `latest`.

Локальная ручная публикация остаётся только как аварийный single-arch fallback:

```bash
TAG=5.0.0 IMAGE_REGISTRY=ghcr.io IMAGE_NAMESPACE=colzphml/mega_games docker compose build
TAG=5.0.0 IMAGE_REGISTRY=ghcr.io IMAGE_NAMESPACE=colzphml/mega_games docker compose push
```

Быстрый вариант скриптом:

```bash
TAG=5.0.0 IMAGE_REGISTRY=ghcr.io IMAGE_NAMESPACE=colzphml/mega_games ./scripts/publish.sh
```

### Первый переход на NeonSportz

Выполните эти шаги перед первым запуском релиза с `schedule-sync`.
Профиль `legacy-week` включает только прежний форматтер.
Не включайте этот профиль при штатном запуске нового стека.
Форматтер и `schedule-sync` используют одну группу `KAFKA_WEEK_CONSUMER_GROUP` и делят события недели при одновременном запуске.

1. В каталоге развернутого проекта сохраните `.env`, `docker-compose.yml`, текущий тег образов и резервную копию Postgres.
   Выполните `docker compose stop discord-kafka-listener` со старым тегом.
   Сохраните курсор Discord и возможность прочитать пропущенные сообщения при возобновлении.
   Если listener пропускает историю, сначала согласуйте обработку сообщений за время остановки.
2. Дождитесь обработки `KAFKA_INPUT_TOPIC` старым процессором.
   Затем дождитесь обработки `KAFKA_WEEK_TOPIC` старым форматтером и `KAFKA_TELEGRAM_WEEK_TOPIC` старым отправителем.
   Для каждой группы проверьте `LAG=0` по всем партициям и сохраните `CURRENT-OFFSET` и `LOG-END-OFFSET`.
   Задайте `WEEK_GROUP` по очереди для `KAFKA_CONSUMER_GROUP`, `KAFKA_WEEK_CONSUMER_GROUP` и `KAFKA_TELEGRAM_WEEK_SENDER_GROUP`.

   ```bash
   docker compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh \
     --bootstrap-server kafka:9092 --describe --group "$WEEK_GROUP"
   ```

3. Проверьте незавершённые задания в Postgres.
   Lag показывает принятые Kafka-события, включая задания, которые ещё ждут в Postgres.
   Повторите проверку lag после завершения заданий. Процессор и форматтер могут записать новые события при обработке очереди.

   ```sql
   SELECT 'discord' AS queue, status, count(*) FROM discord_message_status
   WHERE status IN ('new', 'in_progress') GROUP BY status
   UNION ALL
   SELECT 'formatter', status, count(*) FROM week_message_status
   WHERE status IN ('new', 'in_progress') GROUP BY status
   UNION ALL
   SELECT 'telegram', status, count(*) FROM telegram_week_status
   WHERE status IN ('new', 'in_progress') GROUP BY status;
   ```

4. Просмотрите ошибки на границе во всех трёх таблицах `*_failed` и сверяйте неопределённые отправки с каналом Telegram.
   Для последней опубликованной недели запишите чат, лигу, сезон, стадию, индекс недели и Telegram `message_id`.
   Возьмите Telegram ID из ссылки на пост. Столбец `telegram_week_status.message_id` содержит ключ события Kafka.
   Если неопределённый результат сохранился, отложите переключение до разбора отправки.
5. Остановите прежний форматтер и прежний отправитель.
   Оставьте прежние Kafka-топики, offsets и таблицы Postgres на месте.
   Сохраните `KAFKA_WEEK_CONSUMER_GROUP` и `KAFKA_WEEK_TOPIC` из прежней конфигурации.
   Проверьте, что у группы есть зафиксированный offset на каждой партиции с историей.
   Если offset отсутствует, остановите переход и восстановите подтверждённую границу до запуска `schedule-sync`.
6. Пока listener выключен, проверьте активную неделю в NeonSportz и новые сообщения Discord относительно сохранённого курсора.
   Если активная неделя уже опубликована прежним путём, дождитесь следующей недели перед запуском нового пути.
   Если за время остановки накопились объявления о нескольких неделях, сверьте их вручную.
   Новый отправитель подавляет повторы по своей таблице публикаций, поэтому сверяйте границу с историей канала.
7. Подготовьте новый Compose и тег GHCR по инструкции ниже.
   Скачайте образы через `docker compose pull`.
   Запустите новый `kafka-init` и дождитесь появления `KAFKA_SCHEDULE_CONFIRMED_TOPIC`.
   Для первого перехода используйте пустой топик подтверждений.
   Новая группа отправителя читает каждую партицию с начала, если для неё ещё нет сохранённого offset.
   Запустите только `schedule-sync` и обновлённый `discord-kafka-telegram-week-sender`.

   ```bash
   docker compose up -d --force-recreate --no-deps kafka-init
   docker compose wait kafka-init
   docker compose up -d --no-build schedule-sync discord-kafka-telegram-week-sender
   ```

8. Проверьте `/health` обоих сервисов и `/ready` у `schedule-sync`.
   Возобновите listener с сохранённым курсором.
   После следующего объявления сравните пары с NeonSportz и проверьте один пост в Telegram.
   Убедитесь, что строка в `telegram_week_publications` имеет статус `sent` и содержит Telegram ID поста.

### Возврат к прежней публикации недели

1. Остановите listener, новый отправитель и `schedule-sync`. Сохраните курсор и текущие offsets.
2. Сверьте строки `sent` и `sending` из `telegram_week_publications` с постами в Telegram.
   Статус `sending` после остановки может означать, что Telegram принял пост, а сервис потерял ответ.
   Зафиксируйте итог сверки и ID найденного поста.
   Оставьте публикацию остановленной, пока исход спорной попытки неизвестен.
3. Сверьте необработанные события на `KAFKA_WEEK_TOPIC` и `KAFKA_TELEGRAM_WEEK_TOPIC` с каналом и таблицами Postgres.
   Проверьте также сохранённые задания со статусами `new` и `in_progress`.
   Сохраните новые таблицы и топик подтверждений для анализа и последующего запуска.
   Если в старую цепочку попадут повторные запросы `schedule.recheck` или уже опубликованные недели, отложите возврат до разбора этих записей.
4. Верните сохранённый Compose, конфигурацию и тег прежнего релиза.
   Запустите прежний форматтер и прежний отправитель с их группами Kafka и текущими offsets.
   Проверьте их состояние и возобновите listener с сохранённым курсором.

### 2) Обновление на Raspberry Pi / обычном сервере

При первом обновлении на релиз с `schedule-sync` следуйте разделу «Первый переход на NeonSportz».

```bash
ssh pi '
  set -euo pipefail
  cd /home/colz/envs/mega_games
  git checkout release-5.0
  git pull --ff-only origin release-5.0
  export IMAGE_REGISTRY=ghcr.io
  export IMAGE_NAMESPACE=colzphml/mega_games
  export TAG=5.0.0
  docker compose pull
  docker compose up -d --force-recreate --remove-orphans --no-build
  docker compose ps
'
```

Быстрый вариант скриптом:

```bash
ssh pi "cd /home/colz/envs/mega_games && IMAGE_REGISTRY=ghcr.io IMAGE_NAMESPACE=colzphml/mega_games TAG=5.0.0 ./scripts/deploy.sh"
```

Здесь ничего не пушится напрямую в Raspberry Pi:
- GitHub Actions публикует образы в GHCR.
- Хост только делает `docker compose pull` и `docker compose up -d`.

Если на хосте ещё остался старый registry-конфиг, сначала привести runtime к GHCR:

- в `docker-compose.yml` app-образы должны идти через `${IMAGE_REGISTRY}/${IMAGE_NAMESPACE}/...:${TAG}`
- в `.env` должны быть `IMAGE_REGISTRY=ghcr.io` и `IMAGE_NAMESPACE=colzphml/mega_games`
- для нормального релиза использовать `TAG=X.Y.Z`
- временно можно использовать branch tag `release-ghcr-multiarch-actions`, если релизный тег ещё не опубликован

Проверка после деплоя:

```bash
ssh pi '
  set -euo pipefail
  cd /home/colz/envs/mega_games
  docker compose ps
  docker compose exec -T discord-kafka-listener wget -qO- http://127.0.0.1:8080/health
  docker compose exec -T admin-panel wget -qO- http://127.0.0.1:8081/health
'
```

### 3) Если нет доступа к Raspberry / вашему registry

Запуск на любом Linux/macOS хосте с Docker (локальная сборка без registry):

```bash
git clone https://github.com/colzphml/mega_games.git
cd mega_games
cp .env.example .env
# заполните токены и ключи в .env
docker compose up -d --build
```

Обновление на таком хосте:

```bash
git pull --ff-only
docker compose up -d --build --remove-orphans
```

## SSH Tunnel и URL-ы

Если сервисы подняты на Raspberry и нужны локально, пробросьте порты:

```bash
ssh -N \
  -L 8002:127.0.0.1:8002 \
  -L 9000:127.0.0.1:9000 \
  -L 3000:127.0.0.1:3000 \
  pi
```

`postgres`, `kafka` и консоль MinIO (`9001`) наружу не публикуются — им
тоннель не пробросить, доступ только изнутри хоста (`docker compose exec`).
Строка с `3000` (Grafana) имеет смысл, только если на хосте поднят профиль
`monitoring` (`COMPOSE_PROFILES=monitoring`), иначе порт просто не слушает.

После туннеля:

| Сервис | URL |
|--------|-----|
| Admin Panel | `http://localhost:8002` |
| MinIO (прямые ссылки на картинки) | `http://localhost:9000/game-images/...` |
| Grafana (профиль `monitoring`) | `http://localhost:3000` |

Если вы в одной сети с Raspberry и порты открыты:

| Сервис | URL |
|--------|-----|
| Admin Panel | `http://<RASPBERRY_IP>:8002` |
| MinIO (прямые ссылки на картинки) | `http://<RASPBERRY_IP>:9000/game-images/...` |
| Grafana (профиль `monitoring`) | `http://<RASPBERRY_IP>:3000` |

## MinIO: доступ к картинкам

Для открытия прямых ссылок на объекты нужен публичный download policy для bucket `game-images`.
Выполняется один раз после первого запуска:

```bash
docker compose exec -T minio sh -lc '
  mc alias set local http://127.0.0.1:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" &&
  mc anonymous set download local/game-images &&
  mc anonymous get local/game-images
'
```

## Установка через curl

```bash
curl -fsSL https://raw.githubusercontent.com/colzphml/mega_games/v5.0.0/scripts/install.sh \
  | TAG=v5.0.0 INSTALL_DIR=/opt/mega_games bash
```

Параметры:

- `TAG` — git tag релиза.
- `INSTALL_DIR` — путь установки.
- `NONINTERACTIVE=1` — без интерактива.

## Полезные команды

Логи сервиса:

```bash
docker compose logs -f <service>
```

Healthcheck сервиса вручную (порт `8080`; у `admin-panel` — `8081`):

```bash
docker compose exec <service> wget -qO- http://127.0.0.1:8080/health
```

Kafka consumer (чтение топика):

```bash
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic <topic> --from-beginning
```

Статус всех контейнеров:

```bash
docker compose ps
```

## Хранилища

| Хранилище | Назначение | Порт |
|-----------|-----------|------|
| Postgres | Статусы обработки сообщений | `5432`, только внутри `megagames-net` |
| MinIO | Файлы картинок (S3-совместимо) | `9000` (API, публикуется наружу); консоль `9001` только внутри сети |
| Loki | Агрегация логов контейнеров (профиль `monitoring`) | `3100`, только внутри `megagames-net` |
