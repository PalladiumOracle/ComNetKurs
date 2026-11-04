# Протокол обмена кадрами
## 1. Назначение
Протокол определяет формат кадра, который передаётся между узлами оверлейной сети поверх TCP. Кадр состоит из фиксированного заголовка и переменного payload.

## 2. Раскладка заголовка (24 байта)

| offset | size | field            | тип      | описание                              |
|--------|------|------------------|----------|---------------------------------------|
| 0      | 1    | `version`        | uint8    | версия протокола (сейчас 1)           |
| 1      | 1    | `type`           | uint8    | тип кадра                             |
| 2      | 2    | `flags`          | uint16   | флаги                                 |
| 4      | 8    | `request_id`     | uint64   | идентификатор запроса                 |
| 12     | 4    | `payload_length` | uint32   | длина payload в байтах                |
| 16     | 8    | `reserved`       | uint64   | зарезервировано (сейчас 0)            |

## 3. Типы кадров (поле `type`)

| значение | константа              | назначение                        |
|----------|------------------------|-----------------------------------|
| 1        | `FRAME_TYPE_HELLO`     | приветствие                       |
| 2        | `FRAME_TYPE_HELLO_ACK` | ответ на приветствие              |
| 3        | `FRAME_TYPE_BYE`       | штатное завершение                |
| 4        | `FRAME_TYPE_BYE_ACK`   | подтверждение завершения          |
| 16       | `FRAME_TYPE_DATA`      | прикладные данные                 |

## 4. Ограничения
1) version - сейчас всегда 1. Кадр с другой версией будет отклоняться
2) payload_length ≤ MAX_FRAME_PAYLOAD. Кадр с payload_length > max_frame_payload отклоняется до выделения памяти.
3) request_id - уникален в пределах сессии. Ответ содержит тот же request_id, что и запрос.

## 5. Пример
Кадр "HELLO" с request_id = 42, payload = b"Hello from node2"
offset bytes (hex) расшифровка
0 01 version = 1
1 01 type = FRAME_TYPE_HELLO
2-3 00 00 flags = 0
4-11 00 00 00 00 00 00 00 2A request_id = 42
12-15 00 00 00 10 payload_length = 16
16-23 00 00 00 00 00 00 00 00 reserved = 0
24-39 48 65 6C 6C 6F ... payload = "Hello from node2"

## 6. NodeRecord (E3-1)
Запись об узле, которая хранится в DHT. Подписывается владельцем.

Поля:

| Поле | Тип | Размер | Описание |
|---|---|---|---|
| `owner_id` | bytes | 32 | NodeID владельца |
| `public_key` | bytes | 32 | Ed25519 публичный ключ |
| `host` | string | 2 + len | адрес (UTF-8) |
| `port` | uint16 | 2 | порт |
| `sequence_number` | uint64 | 8 | номер версии (монотонно) |
| `issued_at` | uint64 | 8 | время создания (Unix) |
| `expires_at` | uint64 | 8 | время истечения (Unix) |
| `signature` | bytes | 64 | Ed25519-подпись |

Каноническое представление:
owner_id (32) || public_key (32) || len(host) (2) || host (len) ||
port (2) || sequence_number (8) || issued_at (8) || expires_at (8)

Пример:
owner_id: 6f8f788fce6b15a0... (32 байта)
public_key: a1b2c3d4... (32 байта)
host: "127.0.0.1" (9 байт)
port: 5600
sequence_number: 1
issued_at: 1700000000
expires_at: 1700003600
signature: 9f8e7d6c... (64 байта)