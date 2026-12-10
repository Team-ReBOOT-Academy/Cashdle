# Cashdle

Учебный сервис для проверки торговой гипотезы на исторических данных преподавательской платформы Trading Replay. Предварительная стратегия — пересечение скользящих средних за 5 и 20 закрытых свечей. Автор — Задуев Владислав.

[Описание проекта](docs/project-description.md)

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

В каркасе первого этапа `components` пуст, поскольку внешних зависимостей для проверки пока нет.

Команда `docker stop` отправляет JVM сигнал `SIGTERM`. Spring Boot останавливает приём запросов и даёт текущим запросам завершиться. Фаза штатной остановки ограничена восьмью секундами.

```sh
docker stop cashdle
docker logs --tail 8 cashdle
docker inspect --format '{{.State.ExitCode}}' cashdle
docker rm cashdle
```

В журнале появится `Graceful shutdown complete`. При остановке по `SIGTERM` JVM возвращает код `143`.
