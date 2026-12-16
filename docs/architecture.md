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
        Strategy["Opening Range Reclaim · окно свечей и позиция в памяти"]
        Logs["Журнал · регистрация, свечи и рекомендации"]
        Config -->|"Адрес, темы и идентификаторы"| Client
        Client <-->|"Сериализация и разбор событий"| Payloads
        Client <-->|"Свеча, результат платформы и сигнал"| Strategy
        Client -->|"Состояние брокера и регистрации"| HTTP
        Client -->|"Диагностика событий"| Logs
    end
    Client <-->|"Kafka · SASL_SSL и SCRAM-SHA-256"| Broker["Учебный брокер"]
    Logs -->|"Структурированные записи"| Operator
```

После подтверждения регистрации Cashdle проверяет свечи и публикует связанный сигнал Opening Range Reclaim. Для отслеживания позиции сервис читает свои результаты от платформы. Позиция чтения подтверждается после обработки. [Правила стратегии](stage-4.md)
