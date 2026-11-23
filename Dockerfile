# 1. Базовый легковесный образ с Java 21 JRE
FROM eclipse-temurin:21-jre-alpine

# 2. Рабочая директория внутри контейнера
WORKDIR /app

# 3. Копируем собранный jar-архив в контейнер под фиксированным именем app.jar
COPY target/*.jar app.jar

# 4. Указываем порт, на котором слушает сервис
EXPOSE 8080

# 5. ВАЖНО: exec-форма (в квадратных скобках), чтобы Java была PID 1 и ловила SIGTERM (graceful shutdown)
ENTRYPOINT ["java", "-jar", "app.jar"]