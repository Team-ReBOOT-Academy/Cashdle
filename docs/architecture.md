# Архитектура Cashdle

## Контекст

```mermaid
flowchart LR
    Student["Студент"] -->|"Настраивает и запускает"| Cashdle["Cashdle"]
    Cashdle -->|"HTTP /health и журналы"| Student
    Teacher["Преподаватель"] -->|"Настраивает прогоны"| Replay["Trading Replay"]
    Teacher -->|"Выдаёт доступ и тему свечей"| Student
    Replay -->|"Результаты прогона и портфель"| Student
    Replay -->|"Свечи и ответы регистрации"| Kafka["Учебный брокер Kafka"]
    Kafka -->|"Свечи и ответы регистрации"| Cashdle
    Cashdle -->|"Запрос регистрации, heartbeat и рекомендации"| Kafka
    Kafka -->|"Запрос регистрации, heartbeat и рекомендации"| Replay
    Replay -->|"Результаты рекомендаций"| Kafka
    Kafka -->|"Результаты рекомендаций"| Cashdle
    Cashdle <-->|"Свечи, рекомендации и состояние"| Database["PostgreSQL"]
```

## Компоненты

```mermaid
flowchart LR
    Operator["Оператор"] -->|"GET /health"| HTTP
    subgraph Process["Cashdle · Java 21 / Spring Boot"]
        HTTP["HTTP-контроллер · проверка состояния"]
        Config["Конфигурация из окружения"]
        Client["Kafka-клиент · регистрация, heartbeat и подписка"]
        Payloads["Модели JSON · оболочка и полезная нагрузка"]
        Strategy["Opening Range Reclaim · расчёт сигнала"]
        Store["PostgreSQL-клиент · состояние и очередь отправки"]
        Logs["Журнал · регистрация, свечи и рекомендации"]
        Config -->|"Адрес, темы и идентификаторы"| Client
        Client <-->|"Сериализация и разбор событий"| Payloads
        Client <-->|"Сохранение свечей, отправка и результаты"| Store
        Store <-->|"Снимок состояния, свеча и решение"| Strategy
        Client -->|"Состояние брокера, регистрации и базы"| HTTP
        Client -->|"Диагностика событий"| Logs
    end
    Client <-->|"Kafka · SASL_SSL и SCRAM-SHA-256"| Broker["Учебный брокер"]
    Store <-->|"JDBC · транзакции"| Postgres["PostgreSQL"]
    Logs -->|"Структурированные записи"| Operator
```

После подтверждения регистрации Cashdle проверяет свечи. Сервис сохраняет снимок состояния и рекомендацию одной транзакцией, затем публикует рекомендацию в Kafka. Результаты исполнения обновляют позицию в базе. [Правила стратегии](stage-4.md) · [Восстановление](stage-5.md)
