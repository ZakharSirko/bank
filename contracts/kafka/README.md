# Контракти Kafka-повідомлень

JSON Schema (draft 2020-12) для кожного топіка. Схема — єдине джерело правди про формат повідомлення між сервісами:

| Схема | Топік | Виробник | Споживач |
|---|---|---|---|
| `saga-command` | `account.commands`, `fraud.commands` | transfer-service | account-service, fraud-service |
| `account-reply` | `account.replies` | account-service | transfer-service |
| `fraud-reply` | `fraud.events` | fraud-service | transfer-service |
| `transfer-event` | `transfer.events` | transfer-service | fraud-service |
| `transaction-booked` | `transaction.events` | account-service | transaction-service |
| `choreography-event` | `transfer.choreography` (v2) | transfer-, fraud-, account-service | ті самі (кожен реагує на подію попереднього кроку) |

Перевіряють їх тести `KafkaContractTest` у кожному сервісі (consumer-driven у спрощеному вигляді):
- **виробник** серіалізує свої справжні DTO і перевіряє, що JSON відповідає схемі (і що кожен його тип повідомлення є в `enum` схеми);
- **споживач** десеріалізує `examples` зі схеми у свої DTO, перевіряє Bean Validation і те, що розпізнає кожен тип із `enum`.

Зміна формату без оновлення схеми ламає тест виробника; оновлення схеми, яке не підтримує споживач, ламає тест споживача.
Нові необов'язкові поля дозволені (`additionalProperties: true`): споживачі ігнорують невідомі поля.
