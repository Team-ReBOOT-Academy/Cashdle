# Cashdle

Учебный сервис для проверки торговой гипотезы на исторических данных преподавательской платформы Trading Replay. Выбранная стратегия — возврат цены в диапазон открытия после ложного пробоя нижней границы. Автор — Задуев Владислав.

[Описание проекта](docs/project-description.md) · [Схемы](docs/architecture.md) · [План работ в GitHub Issues](https://github.com/Team-ReBOOT-Academy/Cashdle/milestone/1)

## Локальный запуск

Требуются JDK 21 и Maven 3.9. Соберите JAR и запустите его из корня проекта:

```sh
mvn -B package
java -jar target/cashdle-0.1.0.jar
```

Для остановки нажмите Ctrl+C. По умолчанию локальный процесс слушает `127.0.0.1:8080`. Адрес и порт задаются переменными окружения `HOST` и `PORT`.

## Сборка и запуск в Docker

Требуется работающий Docker с поддержкой Linux-контейнеров. Образ сам собирает JAR с помощью Maven. Команды запускаются из корня проекта:

```sh
docker build -t cashdle .
docker run -d --name cashdle -p 127.0.0.1:8080:8080 cashdle
```

В контейнере приложение слушает `0.0.0.0:8080`. Проброс порта выше делает его доступным на машине запуска.

## Проверка состояния

Пока сервис запущен, выполните в Windows PowerShell:

```powershell
curl.exe -i http://127.0.0.1:8080/health
```

В Linux и macOS используйте `curl -i http://127.0.0.1:8080/health`. Запрос выполняется без авторизации. Ожидается HTTP `200`, `Content-Type: application/json` и следующее тело:

```json
{"status":"UP","service":"cashdle","version":"0.1.0","components":{}}
```

При отключённой интеграции с Kafka `components` пуст. При включённой интеграции он содержит состояния `messageBroker`, `registration` и `database`. Пока ожидается регистрация, недоступен брокер или база, сервис сообщает `DEGRADED`.

Команда `docker stop` отправляет JVM сигнал `SIGTERM`. Spring Boot останавливает приём запросов и даёт текущим запросам завершиться. Фаза штатной остановки ограничена восьмью секундами.

```sh
docker stop cashdle
docker logs --tail 8 cashdle
docker inspect --format '{{.State.ExitCode}}' cashdle
docker rm cashdle
```

В журнале появится `Graceful shutdown complete`. При остановке по `SIGTERM` JVM возвращает код `143`.

## Подключение к Trading Replay

При первом запуске скопируйте `.env.example` в `.env`. Заполните выданные преподавателем учётные данные и тему свечей. Укажите стабильные `ACCOUNT_ID`, `ACCOUNT_NAME`, `GROUP_ID`, `STRATEGY_ID` и `SERVICE_NAME`. Параметр `KAFKA_GROUP_ID` задаёт отдельную техническую группу Kafka. Укажите уникальное для Cashdle значение и сохраните его при повторных запусках. Установите свой `DB_PASSWORD`. По умолчанию Compose создаёт базу `cashdle` с пользователем `cashdle`.

`KAFKA_USERNAME` содержит ключ платформы, который Cashdle также передаёт в поле `secretKey`. `KAFKA_PASSWORD` используется для SASL-аутентификации. Учебный брокер использует `SASL_SSL` с `SCRAM-SHA-256`.

```powershell
docker compose up -d --build --wait
docker compose logs -f cashdle
```

Дождитесь `registration_accepted` в журнале. После запуска прогона в Trading Replay ищите записи `candle_received` и `recommendation_published` с одной исходной свечой. Принятый HOLD проверьте в карточке портфеля в Trading Replay. `registration_rejected` содержит причину отказа, а `kafka_retry` показывает попытку восстановления соединения.

Cashdle рассчитывает `BUY`, `SELL` или `HOLD` по правилам Opening Range Reclaim. Темы рекомендаций и результатов можно задать через `KAFKA_RECOMMENDATION_TOPIC` и `KAFKA_RECOMMENDATION_RESULT_TOPIC`. [Правила стратегии и проверка](docs/stage-4.md) · [Сценарии и проверка HOLD на третьем этапе](docs/stage-3.md)

PostgreSQL сохраняет свечи, рекомендации и состояние стратегии в томе Compose. Flyway применяет миграции при запуске Cashdle. Чтобы перезапустить только сервис, используйте `docker compose restart cashdle`. [Хранение данных и интеграционный тест перезапуска](docs/stage-5.md)
