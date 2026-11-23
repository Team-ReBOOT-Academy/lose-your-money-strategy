# lose-your-money-strategy

Сервис торговой стратегии (`strategy-service`) для интеграции с платформой виртуальной торговли **Teacher Trading Platform**.
 
**Проектный документ:** [docs/project-description.md](docs/project-description.md)  
**Торговая стратегия:** -

---

## Требования к окружению

* **Java:** OpenJDK / Eclipse Temurin 21 (LTS)
* **Docker:** Docker Desktop / Docker Engine 24+ и Docker Compose v2+
* *Maven устанавливать не требуется — используется встроенный Maven Wrapper (`./mvnw`).*

---

## Сборка и запуск без среды разработки

### 1. Локальная сборка через Maven Wrapper

Собрать исполняемый `.jar`-архив без прогона тестов:
```powershell
.\mvnw.cmd clean package -DskipTests
```
*(Для Linux / macOS: `./mvnw clean package -DskipTests`)*

Запустить приложение напрямую:
```powershell
java -jar target/lose-your-money-strategy-0.0.1-SNAPSHOT.jar
```

### 2. Запуск через Docker Compose (рекомендуемый способ)

Собрать образ и запустить контейнер:
```bash
docker compose up --build -d
```

Проверить статус контейнера:
```bash
docker compose ps
```

Остановить контейнер с корректным завершением (graceful shutdown):
```bash
docker compose down
```
