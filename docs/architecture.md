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
    Cashdle -->|"Запрос регистрации, heartbeat и HOLD"| Kafka
    Kafka -->|"Запрос регистрации, heartbeat и HOLD"| Replay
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
        Hold["Проверка свечи и формирование HOLD"]
        Logs["Журнал · регистрация, свечи и рекомендации"]
        Config -->|"Адрес, темы и идентификаторы"| Client
        Client <-->|"Сериализация и разбор событий"| Payloads
        Client <-->|"Свеча и связанная рекомендация"| Hold
        Client -->|"Состояние брокера и регистрации"| HTTP
        Client -->|"Диагностика событий"| Logs
    end
    Client <-->|"Kafka · SASL_SSL и SCRAM-SHA-256"| Broker["Учебный брокер"]
    Logs -->|"Структурированные записи"| Operator
```

После подтверждения регистрации Cashdle проверяет входящие свечи и публикует связанные рекомендации HOLD. Позиция чтения подтверждается после обработки. [Сценарии и требования](stage-3.md)
