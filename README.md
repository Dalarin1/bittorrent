# BitTorrent-клиент

## Сборка и тесты на Linux

Нужны компилятор с поддержкой C++20, CMake 3.20 или новее и заголовки OpenSSL.
Для интеграционных тестов нужен Python 3. Эти команды рассчитаны на Debian и Ubuntu.

```sh
sudo apt install cmake g++ libssl-dev python3
cmake -S . -B build && cmake --build build --parallel 2 && ctest --test-dir build --output-on-failure
```

Запуск клиента с указанием торрента и каталога загрузки.

```sh
./build/main --torrent /path/to/file.torrent --folder ./downloads
```

`python3 build.py` запускает ту же CMake-сборку. Если тесты не нужны, передайте
`-DBUILD_TESTING=OFF` при конфигурации. Тесты используют временный каталог,
локальные сетевые подключения и порты TCP 2710, 6888, 7000, 7001 и UDP 6881.
GitHub Actions запускает сборку и тесты на Ubuntu 24.04.

### Зависимости в репозитории

- Asio 1.36.0, [Boost Software License 1.0](licenses/Asio.txt).
- spdlog 1.17.0, [MIT](licenses/spdlog.txt). Используется заголовочная версия с
  комплектным [fmt](include/spdlog/fmt/bundled/fmt.license.rst).

CMake подключает системный OpenSSL и поддержку потоков.

## Архивный отчёт о патчах

База: коммит `dbafa67` ("[to fix] slopio, pre-fix").

### Два набора патчей

| Папка | Что внутри | Ставить |
|---|---|---|
| `patches/` | 11 исправлений багов (таймауты, куски, трекер, .state, ...) | уже применены |
| `patches-2/` | 3 коммита: хранилище, race-хелперы, **единый PeerConn + отдача** | поверх `patches/` |

### Как применить `patches-2/`
Файлы в репозитории с CRLF, поэтому нужен `--keep-cr`:

    git am --keep-cr patches-2/*.patch
    # или одним куском, без истории:
    git apply --ignore-whitespace all-changes-2.diff

Если ставишь с нуля (без `patches/`), возьми `shitter-fixes-full.bundle`
(все 14 коммитов от `dbafa67`):

    git fetch shitter-fixes-full.bundle fixes:fixes && git checkout fixes

Новых `.cpp` нет, кроме уже существующих; новые заголовки: `wire.hpp`, `race.hpp`.
`sender.hpp/.cpp` остались под прежними именами, но теперь это `Listener`.

### Что изменилось в `patches-2/`
- `PeerConn2` + `SeedServer`/`SeedConn` -> один `PeerConn` (входящий и исходящий,
  качает и отдаёт). `Listener` только принимает сокет и отдаёт его рою.
- Очередь отправки + корутина-писатель; `run() = reader || writer || housekeeper`.
- Отдача: Request/Interested/Cancel, `read_block` (читает 16 КиБ, а не весь кусок),
  Have-рассылка, bitfield первым сообщением, choker (4 слота + оптимистичный).
- Раздача после скачивания (флаг `--no-seed` -- выйти сразу), `uploaded` в трекер,
  корректная остановка по Ctrl+C.
- Важная находка: `operator||` из asio НЕ отменяет соседнюю ветку, если первая
  завершилась исключением. Поэтому обрыв соединения замечался только по таймеру
  (после патча на 180 с -- минуты!). Заменено на `race::first_of/with_timeout`.
  См. `tests/asio_or_operator_demo.cpp`.

### Тесты (`tests/`)
- `itest.py` -- интеграционные: настоящий бинарник против поддельного трекера и пиров
  (4 сценария, 37 проверок: раздача входящему, качаем+отдаём по исходящему и Have,
  `--no-seed`, пир пропал с занятым куском). Запуск:
  `SHITTER_BIN=./shitter python3 tests/itest.py [1|2|3|4]`.
  Нужен Linux/WSL (используется SIGINT) и свободные порты 2710, 6888, 7000, 7001.
- `storage_test.cpp`, `race_test.cpp` -- проверка read/write_range и race-хелперов.
- `test_http.cpp`, `srv.py`, `make_test_torrents.py`, `test_state_files.cpp` -- прежние.

### Что проверено, что нет
- Всё собрано и прогнано в песочнице (Linux, g++ 13) с вырезанной SSL-веткой
  (нет заголовков OpenSSL). Интеграционные тесты проходят: 37 ok, 0 failed.
- НЕ проверено: https-трекеры (SNI), сборка под Windows/MinGW, реальный рой.
- Не сделано (следующие шаги): скользящее окно запросов, DHT, rarest-first, endgame,
  лимит скорости отдачи, UPnP/NAT-PMP, UDP-трекеры, перепроверка файлов при resume.
