# Локальные тесты

На Linux команда CTest запускает тесты TCP-пиров, HTTP-трекера, файловых диапазонов,
сохранения состояния, валидации метаданных и отмены корутин. TCP и UDP используют порты, выделенные ОС.
Тестовый клиент слушает на loopback, а файлы и торренты создаются во временных каталогах.

```sh
cmake -S . -B build
cmake --build build --parallel 2
ctest --test-dir build --output-on-failure
```

Для отдельного интеграционного сценария укажите его номер из диапазона 1–5.

```sh
SHITTER_BIN=./build/main python3 tests/itest.py 5
```

Тест 5 скачивает один кусок, останавливает клиент, повторно запускает его с тем же
каталогом и проверяет, что клиент запрашивает только оставшиеся куски.

Сборка с ASan и UBSan для проверок хранения, состояния и гонок корутин.

```sh
cmake -S . -B build/sanitizers -DBITTORRENT_SANITIZERS=ON
cmake --build build/sanitizers --parallel 1 --target storage_test test_state_files race_test
ctest --test-dir build/sanitizers --output-on-failure -R 'bittorrent\.(storage_test|test_state_files|race)$'
```
