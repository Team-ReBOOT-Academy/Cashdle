# Cashdle

Учебный сервис для проверки торговой гипотезы на исторических данных преподавательской платформы Trading Replay. Предварительная стратегия — пересечение скользящих средних за 5 и 20 закрытых свечей. Автор — Задуев Владислав.

[Описание проекта](docs/project-description.md)

## Локальный запуск

Требуется Python 3.13 с pip. В PowerShell создайте виртуальное окружение и запустите сервер:

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
.\.venv\Scripts\python.exe src/server.py
```

В Linux и macOS создайте окружение командой `python3 -m venv .venv` и используйте `.venv/bin/python` для установки зависимостей и запуска.

Для остановки нажмите Ctrl+C. По умолчанию локальный процесс слушает `127.0.0.1:8080`. Адрес и порт задаются переменными окружения `HOST` и `PORT`.

## Сборка и запуск в Docker

Требуется работающий Docker с поддержкой Linux-контейнеров. Соберите образ и запустите контейнер отдельными командами:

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

Команда `docker stop` отправляет серверу сигнал `SIGINT`. Uvicorn завершает текущие запросы и останавливается.

```sh
docker stop cashdle
docker inspect --format '{{.State.ExitCode}}' cashdle
docker rm cashdle
```

После штатной остановки `docker inspect` выведет `0`.
