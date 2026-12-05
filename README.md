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
`-DBUILD_TESTING=OFF` при конфигурации. GitHub Actions запускает тесты на Ubuntu 24.04.
Для локальной диагностики доступны отдельные сценарии и сборка с ASan/UBSan.
[Как запустить тесты](tests/README.md)

### Зависимости в репозитории

- Asio 1.36.0, [Boost Software License 1.0](licenses/Asio.txt).
- spdlog 1.17.0, [MIT](licenses/spdlog.txt). Используется заголовочная версия с
  комплектным [fmt](include/spdlog/fmt/bundled/fmt.license.rst).

CMake подключает системный OpenSSL и поддержку потоков.

Клиент читает метаданные BitTorrent v1 размером до 16 МиБ и поддерживает
куски размером до 64 МиБ. Повреждённые или неподдерживаемые метаданные
отклоняются до запуска сети и создания целевых файлов.

## Архивный отчёт о патчах

База: коммит `dbafa67` ("[to fix] slopio, pre-fix").

Оба набора патчей входят в историю `main`. Исходные архивы сохранены в истории Git.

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
