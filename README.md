# ComNetKurs - Защищённая оверлейная сеть передачи данных на основе пиринговых протоколов

Курсовой проект: p2p-оверлейная сеть на протоколе **Kademlia DHT** с TLS-1.3
взаимной аутентификацией, end-to-end туннелем, поблочной передачей файлов и
комплектом экспериментов.

## Архитектура

```
src/p2p/
├── config.py            # NodeConfig 
├── logging_setup.py     # логи .log + .jsonl
├── identity/            # Identity (Ed25519), локальный CA, сертификаты TLS
├── protocol/            # кадр >BBHQIQ (24 байта), потоковый декодер,
│                        #   replay-защита (session_nonce + счётчик в reserved)
├── transport/           # asyncio TCP + TLS 1.3 (mutual auth), NodeID из сертификата
├── dht/                 # XOR-метрика, k-bucket, итеративный lookup (alpha=3),
│                        #   NodeRecord/AliasRecord (подпись, TTL, sequence),
│                        #   валидация, репликация R=3
├── tunnel/              # маршрут, end-to-end крипто
│                        #   (X25519 + HKDF + ChaCha20Poly1305), конечный автомат,
│                        #   ACK end-to-end, дедупликация, восстановление
├── filetransfer.py      # поблочная передача, SHA-256 блоков и корневого
│                        #   хеша, дедупликация повторяющихся блоков
├── netem.py             # эмуляция сетевых условий (задержка/джиттер/потери)
└── node/node.py         # узел: маршрутизация кадров, DHT-RPC, туннель, файлы
```

## Установка

```bash
python -m venv .venv
.venv\Scripts\activate        # Windows
pip install -e ".[dev]"
```

Требования: Python ≥ 3.11, `pyyaml`, `cryptography`; для тестов — `pytest`,
`pytest-asyncio`; для графиков — `matplotlib`, `numpy`.

## Тесты

```bash
python -m pytest tests -q          # 157 тестов (unit + integration)
```

## Сценарии и эксперименты

| Скрипт | Этап | Что проверяет | Результаты |
|---|---|---|---|
| `scripts/run_e2-9.py` | 2 | bootstrap star/ring, lookup | `data/check/E2*` |
| `scripts/run_e3-4.py`, `run_e3-7.py` | 3 | записи, TTL, обслуживание | `data/check/E3*` |
| `scripts/run_e5.py` | 5 | туннель: построение, непрозрачность, ACK, восстановление, 3 ретранслятора | `data/check/E5/` |
| `scripts/run_e6.py` | 6 | масштаб N=12/15, star/ring, невырожденность, 30 lookup, отказы | `data/check/E6/` |
| `scripts/run_e7.py` | 7 | расширение сети, передача файлов (SHA-256, дедупликация), netem | `data/check/E7/` |
| `scripts/experiment.py` | 8 | 5 серий эксперимента (сходимость, lookup, отказы хранителей/ретрансляторов, передачи) | `data/experiment/` |
| `scripts/generate_results.py` | 8 | таблицы (CSV/MD), графики (PNG), интерпретация | `data/results/` |


Графики: `data/results/plots/*.png` (задержки lookup, сходимость, передачи,
отказы, сравнение p95).

## Конфигурация
configs/node1.yaml, configs/node2.yaml конфиги узлов.



