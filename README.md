# lose-your-money-strategy

Сервис торговой стратегии (`strategy-service`) для интеграции с преподавательской платформой виртуальной торговли **Teacher Trading Platform**. Построен на **Java 21 + Spring Boot 4.1.2 + Spring Kafka** по принципам **Clean Architecture (Ports & Adapters), DDD и SOLID**.

* **Автор:** Гельфгат (группа МПБ-401)
* **Проектный документ и схемы:** [docs/project-description.md](docs/project-description.md)
* **Сценарии использования и требования:** [docs/use-cases.md](docs/use-cases.md)
* **Матрица тестового покрытия (Этапы 1–5):** [docs/test-coverage.md](docs/test-coverage.md)
* **Архитектурные диаграммы:** [Контекстная схема](docs/diagrams/context-diagram.drawio.png) | [Компонентная схема](docs/diagrams/component-diagram.drawio.png) | [Диаграмма последовательности (UC-1)](docs/diagrams/sequence-uc1-registration.png)
* **Доска задач (GitHub Projects):** [lose-your-money-strategy](https://github.com/orgs/Team-ReBOOT-Academy/projects/4/views/2)
* **Торговая стратегия:** **Bollinger Bands Intraday** (`bollinger-bands-gelfgat`, симметричная Long + Short, конфигурируется через `STRATEGY_TYPE=bollinger-bands` / `hold`).
  * **Параметры по умолчанию:** окно `N = 20` свечей текущей торговой даты (`STRATEGY_WINDOW_SIZE`), множитель стандартного отклонения `k = 2.0` (`STRATEGY_STD_DEV_MULTIPLIER`), объём входа `1` лот (`STRATEGY_ORDER_LOTS`), фильтр минимальной ширины канала `0.0005` (`STRATEGY_MIN_BANDWIDTH_RATIO`).
  * **Прогрев и сессия:** до накопления `20` свечей за `tradingDate` возвращается `HOLD` с метаданными прогрева; свечи выходных дней не отбрасываются; новые входы запрещены в `OUTSIDE_MAIN_SESSION`, `MAIN_SESSION_WARMUP` и `FLATTEN`; в `FLATTEN` открытая позиция закрывается явным сигналом с `metadata.positionEffect = "CLOSE"` и `metadata.targetPosition = 0` (фактическая позиция синхронизируется по `strategy.recommendation.result`).

---

## Требования к окружению

* **Java:** OpenJDK / Eclipse Temurin 21 (LTS)
* **Docker:** Docker Desktop / Docker Engine 24+ и Docker Compose v2+
* *Maven устанавливать не требуется — используется встроенный Maven Wrapper (`./mvnw` / `mvnw.cmd`).*

---

## Конфигурация и секреты (`.env`)

Все изменяемые параметры и учётные данные передаются через переменные окружения. **Секреты не хранятся в Git** (`.env` добавлен в `.gitignore`).

1. Скопируйте шаблон переменных окружения:
   ```powershell
   Copy-Item .env.example .env
   ```
2. Заполните в `.env` значения, выданные преподавателем (`KAFKA_USERNAME`, `KAFKA_PASSWORD`, `ACCOUNT_SECRET_KEY`, `CANDLE_TOPIC`, `ACCOUNT_ID`, `ACCOUNT_NAME`, `GROUP_ID`, `KAFKA_GROUP_ID`).
3. Для локального запуска без подключения к Kafka установите `KAFKA_ENABLED=false`.

| Переменная | Назначение | Значение по умолчанию |
| :--- | :--- | :--- |
| `SERVICE_NAME` | Стабильное имя сервиса (`producer` и `/health`) | `lose-your-money-strategy` |
| `APP_VERSION` | Версия приложения (SemVer) | `1.0.0` |
| `SERVER_PORT` | Порт HTTP-сервера | `8080` |
| `KAFKA_ENABLED` | Включить подключение к брокеру Kafka (`true`/`false`) | `false` |
| `KAFKA_BOOTSTRAP_SERVERS` | Адрес защищённого брокера Kafka | `omsu.7bits.it:9094` |
| `KAFKA_USERNAME`, `KAFKA_PASSWORD` | Учётные данные `SASL_SSL / SCRAM-SHA-256` | *(секрет, из `.env`)* |
| `KAFKA_GROUP_ID` | Уникальный технический `group.id` студента | `lose-your-money-strategy-v1` |
| `KAFKA_CANDLES_SEEK_TO_END` | Прыжок в хвост топика при старте (для `REALTIME`) | `false` |
| `CANDLE_TOPIC` | Имя топика свечей от преподавателя | *(из `.env`)* |
| `ACCOUNT_SECRET_KEY` | Регистрационный ключ `secretKey` платформы | *(секрет, из `.env`)* |
| `ACCOUNT_ID`, `ACCOUNT_NAME`, `GROUP_ID`, `STRATEGY_ID` | Стабильные идентификаторы студента, учебной группы и стратегии | *(из `.env`)* |
| `STRATEGY_TYPE` | Реализация `TradingStrategy` (`bollinger-bands` / `hold`) | `bollinger-bands` |
| `STRATEGY_WINDOW_SIZE` | Размер скользящего окна свечей (и минимальный прогрев `N`) | `20` |
| `STRATEGY_STD_DEV_MULTIPLIER` | Множитель стандартного отклонения `k` полос Боллинджера | `2.0` |
| `STRATEGY_ORDER_LOTS` | Базовый объём входа в лотах | `1` |
| `STRATEGY_MIN_BANDWIDTH_RATIO` | Минимальная ширина канала для фильтрации плоского рынка | `0.0005` |
| `DB_ENABLED` | Включить хранилище PostgreSQL + Flyway (`true`/`false`) | `false` *(в Docker `true`)* |
| `DB_URL`, `DB_USERNAME`, `DB_PASSWORD` | Параметры подключения к PostgreSQL 16 | *(из `.env` / Compose)* |

---

## Сборка, тестирование и запуск без среды разработки

### 1. Сборка и прогон автоматических тестов (Maven Wrapper)

```powershell
.\mvnw.cmd clean package
```
*(Для Linux / macOS: `./mvnw clean package`)*

Локальный запуск собранного `.jar` (при `KAFKA_ENABLED=false`):
```powershell
java -jar target/lose-your-money-strategy-0.0.1-SNAPSHOT.jar
```

### 2. Запуск через Docker Compose (рекомендуемый способ)

Предварительно соберите свежий `.jar` командой выше, заполните `.env` и запустите контейнер:
```bash
docker compose up --build -d
```

Просмотр логов и статуса:
```bash
docker compose ps
docker compose logs -f
```

Остановка с корректным завершением процесса (`graceful shutdown`):
```bash
docker compose down
```

---

## Проверка состояния (`GET /health`)

Эндпоинт доступен без авторизации: `GET http://localhost:8080/health` (HTTP `200 OK`, `Content-Type: application/json`).

```json
{
  "status": "UP",
  "service": "lose-your-money-strategy",
  "version": "1.0.0",
  "components": {}
}
```
При включённой интеграции с Kafka (`KAFKA_ENABLED=true`) и/или PostgreSQL (`DB_ENABLED=true`) в `components` добавляются статусы `messageBroker` и `database` (`UP` / `DOWN` / `UNKNOWN`), а при недоступности любого из них общий `status` автоматически переходит в `DEGRADED`.
