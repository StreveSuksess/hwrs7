# Checklist — HW-07 Raft (10/10)

## Базовая инфраструктура (1.0 балл)
- [x] 5 узлов (`n1`…`n5`) и CLI — отдельные процессы с отдельными `--data-dir`
- [x] TCP-соединения, JSON Lines (1 JSON на строку + `\n`)
- [x] `put <key> <value>` работает на живом кластере
- [x] `get <key>` работает, читает с лидера
- [x] `status` показывает таблицу по всем 5 узлам
- [x] `leader` показывает единственного лидера с его term
- [x] `logDump [--node <id>]` выводит журнал узла

## Leader Election (2.0 балла)
- [x] Стартовая роль — FOLLOWER у всех узлов
- [x] Election timeout случайный из диапазона [150, 300] мс (настраивается через `setElectionTimeout`)
- [x] Таймер сбрасывается при получении валидного AppendEntries/heartbeat
- [x] При истечении таймера узел переходит в CANDIDATE: `currentTerm++`, `votedFor = self`
- [x] `currentTerm`/`votedFor` записаны на диск ДО отправки RequestVoteResponse
- [x] RequestVote реализует up-to-date check (сравнение lastLogTerm, lastLogIndex)
- [x] Каждый узел голосует не более одного раза в одном term'е
- [x] Победитель (≥3 голосов) немедленно рассылает heartbeat
- [x] Split vote → новый term (election timeout снова истекает, term++)
- [x] Heartbeat interval = 50 мс (пустой AppendEntries от лидера)
- [x] Универсальное правило: `msg.term > currentTerm` → FOLLOWER + сброс votedFor

## Log Replication (2.5 балла)
- [x] `CLIENT_PUT` на не-лидера → `NOT_LEADER` + `leaderHint`
- [x] Лидер записывает LogEntry в log на диск ДО рассылки AppendEntries
- [x] `logOk` вычисляется корректно: `log.len >= prefixLen && log[prefixLen-1].term == prefixTerm`
- [x] При `logOk=false` follower отвечает `success=false`
- [x] AppendEntriesLocal: усечение конфликтующего хвоста
- [x] AppendEntriesLocal: дозапись новых записей
- [x] Follower записывает suffix на диск ДО отправки `success=true`
- [x] AppendEntriesLocal: deliver — применяет `log[commitIndex:leaderCommit]` к kv
- [x] Лидер делает backtrack (`sentLength[follower]--`) при `success=false`
- [x] CommitLogEntries: commit по majority (≥3 ack)
- [x] **Оговорка про term**: лидер фиксирует только если `log[max(ready)-1].term == currentTerm`
- [x] Ответ клиенту OK только после commit соответствующей записи
- [x] `get` читается с применённого `kv` после `lastApplied`

## Persistent State (1.0 балл)
- [x] `currentTerm`, `votedFor` — в `meta.json`
- [x] `log[]` — в `log.jsonl` (append-only)
- [x] `--fsync on` (по умолчанию): `fsync()`/`FileChannel.force(true)` на каждую запись до сетевого ответа
- [x] `--fsync off`: без force() (только для бенчмарка части C)
- [x] Recovery при старте: прочитать meta + replay log; `role = FOLLOWER`; `commitIndex/lastApplied = 0`
- [x] После `killNode` + `startNode` узел догоняет кластер через AppendEntries

## Сценарии и наблюдаемость (0.5 балла)
- [x] `killNode <id>` отправляет KILL → узел завершается (`exitProcess`)
- [x] `startNode <id>` поднимает новый процесс с тем же `--data-dir`
- [x] `partition <g1> <g2>` → узлы блокируют сообщения друг другу
- [x] `healPartition` → убирает блокировки, кластер сходится
- [x] `setDelay <id> <ms>` → исходящие RPC от узла задерживаются на ms миллисекунд
- [x] `logDump`/`status` корректно показывают расхождения журналов

## Бенчмарки + report.md (1.0 балл)
- [x] `bench` выполнен ≥7 прогонов
- [x] `benchmarks/results.csv` с полями: part, scenario, liveNodes, electionTimeoutMs, fsync, threads, totalOps, throughputOpsSec, avgMs, p50Ms, p95Ms, p99Ms, failoverMs
- [x] `report.md`: таблица всех прогонов
- [x] График 1: throughput vs liveNodes (часть A)
- [x] График 2: failoverMs vs electionTimeout (часть B)
- [x] График 3: latency fsync=on vs fsync=off (часть C)
- [x] Объяснение: почему throughput меняется и почему 2 убитых — предел
- [x] Объяснение: trade-off election timeout
- [x] Объяснение: стоимость fsync

## Качество кода — Архитектура (1.0 балл)
- [x] Чёткое разделение слоёв: raft, storage, network, kv — отдельные пакеты
- [x] `DurableState` interface (может быть подменён in-memory реализацией)
- [x] Модели сообщений в отдельном пакете `protocol`
- [x] Нет "больших классов" и spaghetti-code
- [x] Зависимости на инфраструктуру идут через интерфейсы

## Качество кода — Concurrency & Читаемость (1.0 балл)
- [x] Нет гонок: ручной аудит блокировок
- [x] Lock не удерживается во время сетевых вызовов; disk write (1 fsync per batch) под локом допустимо
- [x] Таймауты на всех сетевых вызовах (dial, read, write)
- [x] Структурированные логи: term, role, nodeId, action, commitIndex
- [x] Единый стиль кода (Kotlin idiomatic)

## Демо-сценарии (demo-scenario.md)
- [x] Сценарий 1: нормальная работа — put/get/status/logDump
- [x] Сценарий 2: падение лидера + восстановление
- [x] Сценарий 3: partition — split vote + сходимость после healPartition
- [x] Сценарий 4: расходящийся журнал — setDelay + killNode + backtrack
- [x] Сценарий 5: аналогия с Paxos (план объяснения)

## Документация
- [x] `README.md`: архитектура, persistent state, инварианты log-before-reply, инструкция запуска
- [x] `demo-scenario.md`: копируемые пошаговые команды для всех 5 сценариев

## Бонус (+1.0 балл, срок 2026-06-27 20:00)
- [ ] PR открыт и код сдан до дедлайна
