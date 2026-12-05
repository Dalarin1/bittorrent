# Патчи для Dalarin1/shitter

База: коммит `dbafa67` ("[to fix] slopio, pre-fix").

## Тесты (`tests/`)
- `itest.py` -- интеграционные: настоящий бинарник против поддельного трекера и пиров
  (4 сценария, 37 проверок: раздача входящему, качаем+отдаём по исходящему и Have,
  `--no-seed`, пир пропал с занятым куском). Запуск:
  `SHITTER_BIN=./shitter python3 tests/itest.py [1|2|3|4]`.
  Нужен Linux/WSL (используется SIGINT) и свободные порты 2710, 6888, 7000, 7001.
- `storage_test.cpp`, `race_test.cpp` -- проверка read/write_range и race-хелперов.
- `test_http.cpp`, `srv.py`, `make_test_torrents.py`, `test_state_files.cpp` -- прежние.

## Что проверено, что нет
- Всё собрано и прогнано в песочнице (Linux, g++ 13) с вырезанной SSL-веткой
  (нет заголовков OpenSSL). Интеграционные тесты проходят: 37 ok, 0 failed.
- НЕ проверено: https-трекеры (SNI), сборка под Windows/MinGW, реальный рой.
- Не сделано (следующие шаги): скользящее окно запросов, DHT, rarest-first, endgame,
  лимит скорости отдачи, UPnP/NAT-PMP, UDP-трекеры, перепроверка файлов при resume.
