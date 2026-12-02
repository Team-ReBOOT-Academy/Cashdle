# ma-crossover-strategy

Учебный сервис для проверки торговой гипотезы на исторических данных преподавательской платформы Trading Replay. Предварительная стратегия — пересечение скользящих средних за 5 и 20 закрытых свечей. Автор — Задуев Владислав.

[Описание проекта](docs/project-description.md)

## Локальный запуск

Требуется Node.js 24 с npm. Установка зависимостей не нужна.

```sh
npm run check
npm start
```

Для остановки нажмите Ctrl+C. По умолчанию локальный процесс слушает `127.0.0.1:8080`. Адрес и порт задаются переменными окружения `HOST` и `PORT`.

## Сборка и запуск в Docker

Требуется работающий Docker с поддержкой Linux-контейнеров. Соберите образ и запустите контейнер отдельными командами:

```sh
docker build -t ma-crossover-strategy .
docker run -d --name ma-crossover-strategy -p 127.0.0.1:8080:8080 ma-crossover-strategy
```

В контейнере приложение слушает `0.0.0.0:8080`. Проброс порта выше делает его доступным на машине запуска.

## Проверка состояния

Пока сервис запущен, выполните:

```sh
curl -i http://127.0.0.1:8080/health
```

В Windows PowerShell можно использовать `curl.exe`. Запрос выполняется без авторизации. Ожидается HTTP `200`, `Content-Type: application/json` и следующее тело:

```json
{"status":"UP","service":"ma-crossover-strategy","version":"0.1.0","components":{}}
```

Для штатной остановки контейнера выполните:

```sh
docker stop ma-crossover-strategy
docker rm ma-crossover-strategy
```
