# hwrs7 — Raft Consensus KV Store (Kotlin)

KV-хранилище на 5 узлах с реализацией алгоритма Raft на чистом Kotlin/JVM без сторонних Raft-библиотек.

## Архитектура

```
hwrs7/
├── build.gradle.kts                   # Сборка (Kotlin DSL + Shadow plugin)
├── settings.gradle.kts
├── src/main/kotlin/
│   ├── protocol/Messages.kt           # Все типы сообщений (Raft + клиентские)
│   ├── storage/
│   │   ├── DurableState.kt            # Интерфейс персистентности
│   │   └── FileStorage.kt             # Реализация: meta.json + log.jsonl, опциональный fsync
│   ├── kv/KVStateMachine.kt           # In-memory KV, применяет закоммиченные записи лога
│   ├── raft/
│   │   ├── RaftNode.kt                # Состояние ноды, публичный API, transitions
│   │   ├── RaftTimers.kt              # ElectionTimer и HeartbeatTimer
│   │   ├── Election.kt                # startElection, handleRequestVote, handleRequestVoteResp
│   │   ├── Replication.kt             # handleAppendEntries, appendEntriesLocal, handleAppendEntriesResp
│   │   └── Commit.kt                  # handleClientPut, commitLogEntries, resolvePendingClients
│   ├── network/
│   │   ├── TcpServer.kt               # Приём TCP-соединений, JSON Lines
│   │   └── TcpClient.kt               # Отправка: send и sendAndReceive
│   ├── node/NodeMain.kt               # Точка входа процесса ноды
│   └── cli/CliMain.kt                 # Точка входа CLI
├── scripts/
│   ├── start_cluster.sh               # Запуск всех 5 нод
│   └── stop_cluster.sh                # Остановка всех нод
└── data/                              # Создаётся при запуске (n1/, n2/, ...)
```

### Ключевые архитектурные решения

- **Нет сторонних Raft-библиотек** — реализация с нуля на Kotlin/JVM
- **`ReentrantLock` с `lock.withLock {}`** — Java-потоки, без корутин
- **Лок отпускается перед сетевым I/O** — все TCP-отправки происходят вне лока (`startElection`, `becomeLeader`, `replicateLog`, `resolvePendingClients`); дисковые записи (один вызов `saveMeta` или `appendLogBatch`) выполняются под локом для соблюдения log-before-reply
- **Log-before-reply** — `storage.appendLog()` / `storage.saveMeta()` завершаются до любого `reply()`
- **Проверка term при коммите** — коммитируются только записи текущего term (Raft §5.4.2)
- **Индексы как длины** — `commitIndex`, `prefixLen`, `ack` — это количество записей, не 0-based индексы

### Протокол сообщений

Sealed-класс `Message` с вложенными data-классами для каждого типа. `MessageType` enum используется как дискриминатор при десериализации. Jackson сериализует в JSON Lines через TCP.

### Персистентность

- `data/<nodeId>/meta.json` — `{"currentTerm": N, "votedFor": "nX"}`, перезаписывается при каждом изменении term/голоса
- `data/<nodeId>/log.jsonl` — append-only лог, одна строка = `{"term": N, "command": "put k v"}`
- `data/<nodeId>/commit.json` — `{"commitIndex": N}`, оптимизация старта (не требование корректности)
- `--fsync off` отключает `FileChannel.force(true)` для ускорения бенчмарков

---

## Сборка

```bash
./gradlew nodeJar cliJar
# Результат:
#   build/libs/node.jar
#   build/libs/cli.jar
```

---

## Запуск

### Запустить кластер

```bash
bash scripts/start_cluster.sh
```

Ноды слушают порты 8001–8005. Логи: `/tmp/raft-n*.log`

### Остановить кластер

```bash
bash scripts/stop_cluster.sh
```

### Запустить одну ноду вручную

```bash
java -jar build/libs/node.jar \
  --id n1 --port 8001 \
  --data-dir ./data \
  --peers n2=localhost:8002,n3=localhost:8003,n4=localhost:8004,n5=localhost:8005 \
  --fsync on
```

---

## CLI-команды

```bash
# KV-операции
java -jar build/libs/cli.jar put mykey myvalue
java -jar build/libs/cli.jar get mykey

# Состояние кластера
java -jar build/libs/cli.jar leader
java -jar build/libs/cli.jar status
java -jar build/libs/cli.jar logDump
java -jar build/libs/cli.jar logDump --node n1

# Инъекция отказов
java -jar build/libs/cli.jar killNode n3
java -jar build/libs/cli.jar startNode n3
java -jar build/libs/cli.jar partition n1,n2 n3,n4,n5
java -jar build/libs/cli.jar healPartition
java -jar build/libs/cli.jar setDelay n1 100
java -jar build/libs/cli.jar setElectionTimeout 150 300

# Бенчмарк
java -jar build/libs/cli.jar bench --puts 1000 --threads 10
java -jar build/libs/cli.jar bench --puts 5000 --threads 20 --read-ratio 0.5
```

### Переменные окружения

| Переменная | По умолчанию | Описание |
|------------|-------------|----------|
| `RAFT_PEERS` | `n1=localhost:8001,...,n5=localhost:8005` | Адреса нод для CLI |
| `RAFT_DATA_DIR` | `./data` | Директория данных для `startNode` |
| `RAFT_FSYNC` | `on` | Режим fsync для `startNode` |

---

## Детали реализации Raft

### Выборы лидера
- Случайный таймаут: 150–300 мс (настраивается через `setElectionTimeout`)
- Up-to-date check: `(lastLogTerm, lastLogIndex)` кандидата должны быть ≥ фолловера
- Требуется большинство голосов (3 из 5)

### Репликация лога
- Лидер шлёт `AppendEntries` с `prefixLen`, `prefixTerm`, `suffix`, `leaderCommit`
- Фолловер проверяет `logOk`: `log.size >= prefixLen && (prefixLen==0 || log[prefixLen-1].term == prefixTerm)`
- При конфликте: усекает лог в точке расхождения, дозаписывает записи лидера
- При failure: лидер уменьшает `sentLength[peer]` на 1 и повторяет

### Правило коммита
- Запись на позиции `L` коммитируется когда `ackedLength[node] >= L` у большинства нод
- **И** `log[L-1].term == currentTerm` (безопасность Raft: нельзя коммитировать записи старых term напрямую)
- Записи старых term коммитируются транзитивно вместе с записью текущего term

### Инъекция отказов
- `SET_PARTITION`: нода отбрасывает исходящие сообщения заблокированным пирам
- `SET_DELAY`: добавляет искусственную задержку ко всем исходящим RPC
- `KILL`: `exitProcess(0)` — нода перезапускается с сохранённым состоянием
