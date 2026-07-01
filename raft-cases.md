# Raft — критичные кейсы пошагово

Для каждого кейса: начальное состояние нод → что передаётся (с полями) → что хранится после → что сломалось бы без этого механизма.

Обозначения: `T` — term, `VF` — votedFor, `CI` — commitIndex, `log` — список записей `[(term, cmd)]`.

---

## 1. Нормальные выборы (3 ноды, нет лидера)

### Начальное состояние

| Нода   | T | VF   | role      | log |
|--------|---|------|-----------|-----|
| node1  | 0 | null | FOLLOWER  | []  |
| node2  | 0 | null | FOLLOWER  | []  |
| node3  | 0 | null | FOLLOWER  | []  |

У node1 сработал `ElectionTimer` первым (случайный таймаут).

### Шаг 1 — node1 вызывает `startElection()`

Записывает на диск **до** отправки:
```
meta.json: { "currentTerm": 1, "votedFor": "node1" }
```

Состояние node1 в памяти:
```
T=1, VF="node1", role=CANDIDATE, votesGranted={"node1"}
```

Отправляет всем (под локом читает поля, потом unlock, потом шлёт):
```json
{ "type": "REQUEST_VOTE", "term": 1, "candidateId": "node1", "lastLogIndex": 0, "lastLogTerm": 0 }
```

`lastLogIndex: 0` и `lastLogTerm: 0` — лог пустой, нечего указывать.

**Что было бы без записи на диск перед отправкой**: node1 упала после отправки но до записи. При старте `T=0, VF=null`. node1 снова стартует election в term=1 и голосует за себя — **два голоса от одной ноды в одном term**. Нарушение.

### Шаг 2 — node2 получает `RequestVote`

Проверка в `handleRequestVote`:
```
myLastTerm = 0   (лог пустой)
logOk = (1 > 0) || (1 == 0 && 0 >= 0)  →  true
grant = (1 >= 0) && (null == null || null == "node1") && logOk  →  true
```

Записывает на диск:
```
meta.json: { "currentTerm": 1, "votedFor": "node1" }
```

Отвечает:
```json
{ "type": "REQUEST_VOTE_RESP", "nodeId": "node2", "term": 1, "voteGranted": true }
```

node3 делает то же самое.

**Что было бы без записи votedFor на диск**: node2 упала и поднялась снова. `VF=null`. Другой кандидат в том же term=1 прислал `RequestVote` — node2 голосует снова. **Два лидера в одном term**.

### Шаг 3 — node1 получает ответ от node2

```
votesGranted = {"node1", "node2"}  →  size=2 >= majority=2
```

Вызывает `becomeLeader()`:
```
role = LEADER
sentLength  = { "node2": 0, "node3": 0 }   // шлём с начала
ackedLength = { "node1": 0, "node2": 0, "node3": 0 }
```

Сразу рассылает heartbeat всем — пустой `AppendEntries`:
```json
{ "type": "APPEND_ENTRIES", "term": 1, "leaderId": "node1",
  "prefixLen": 0, "prefixTerm": 0, "leaderCommit": 0, "suffix": [] }
```

Фолловеры получают, сбрасывают election timer. Кластер стабилизирован.

---

## 2. Split vote (3 ноды стартуют одновременно)

### Начальное состояние

Все три ноды стартуют с одинаковым таймаутом (гипотетически).

node1 и node2 одновременно начинают election с `T=1`.

### Развитие

- node1 отправляет `RequestVote(term=1, candidateId="node1")` → node3 отвечает `voteGranted=true`
- node2 отправляет `RequestVote(term=1, candidateId="node2")` → node3 уже проголосовала за node1, отвечает `voteGranted=false`
- node1 получает голоса: `{node1, node3}` — большинство, становится лидером

Но если node3 ответила node2 раньше:
- node2 голоса: `{node2, node3}` → лидер
- node1 голоса: `{node1}` — не хватает

Если node3 не успела ответить никому до следующего таймаута:
- node1: 1 голос, node2: 1 голос → **split vote**, никто не победил
- У всех новый случайный таймаут → следующий election в term=2

**Почему рандомный таймаут решает проблему**: вероятность одновременного старта второй раз мала. Первый кто проснётся — пошлёт `RequestVote` и успеет собрать голоса пока остальные ещё спят.

**Что было бы с фиксированным таймаутом**: split vote повторялся бы бесконечно. Именно поэтому `ElectionTimer.pickTimeout()` берёт случайное число из `[electionMinMs, electionMaxMs]`.

---

## 3. Нормальная репликация — клиент пишет `put x 42`

### Начальное состояние (node1 — лидер, term=1)

| Нода   | T | role   | log          | CI | sentLength       | ackedLength      |
|--------|---|--------|--------------|-----|------------------|------------------|
| node1  | 1 | LEADER | []           | 0  | {n2:0, n3:0}     | {n1:0,n2:0,n3:0} |
| node2  | 1 | FOLLOWER | []         | 0  | —                | —                |
| node3  | 1 | FOLLOWER | []         | 0  | —                | —                |

### Шаг 1 — `handleClientPut` на node1

Создаёт запись:
```
entry = LogEntry(term=1, command="put x 42")
```

Добавляет в память и на диск **до** ответа клиенту:
```
raftLog = [(1, "put x 42")]
log.jsonl: {"term":1,"command":"put x 42"}\n
ackedLength["node1"] = 1
pendingClients = [PendingClient(requestId="req-1", commitLen=1, reply=...)]
```

Вызывает `replicateLog(node2)` и `replicateLog(node3)`.

### Шаг 2 — `replicateLog(node2)`

```
prefixLen = sentLength["node2"] = 0
suffix    = raftLog.drop(0) = [(1, "put x 42")]
```

Отправляет:
```json
{ "type": "APPEND_ENTRIES", "term": 1, "leaderId": "node1",
  "prefixLen": 0, "prefixTerm": 0, "leaderCommit": 0,
  "suffix": [{"term":1,"command":"put x 42"}] }
```

`prefixTerm: 0` — потому что `prefixLen=0`, перед суффиксом ничего нет.

### Шаг 3 — node2 получает `AppendEntries`

```
logOk = (raftLog.size=0 >= prefixLen=0) && (prefixLen==0 || ...)  →  true
```

`appendEntriesLocal(prefixLen=0, leaderCommit=0, suffix=[...])`:
```
firstConflict = null  (лог пустой, нечего сравнивать)
newEntries = suffix.subList(0-0, 1) = [(1, "put x 42")]
```

Пишет на диск (batch fsync):
```
log.jsonl: {"term":1,"command":"put x 42"}\n
```

Добавляет в память:
```
raftLog = [(1, "put x 42")]
```

`leaderCommit=0 > commitIndex=0` — ложь, ничего не применяет к KV.

Отвечает:
```json
{ "type": "APPEND_ENTRIES_RESP", "nodeId": "node2", "term": 1, "ack": 1, "success": true }
```

`ack = prefixLen + suffix.size = 0 + 1 = 1`.

### Шаг 4 — node1 получает ответ от node2

`handleAppendEntriesResp`:
```
success=true, ack=1 >= ackedLength["node2"]=0  →  обновляем
sentLength["node2"]  = 1
ackedLength["node2"] = 1
```

Вызывает `commitLogEntries()`:
```
maxAcked = max(ackedLength) = 1
length=1: ackCount = count where ackedLength[n] >= 1
  node1: ackedLength["node1"]=1 ✓
  node2: ackedLength["node2"]=1 ✓
  node3: ackedLength["node3"]=0 ✗
ackCount=2 >= majority=2  &&  raftLog[0].term=1 == currentTerm=1  →  COMMIT
```

Применяет к KV:
```
kv.apply("put x 42")  →  map["x"] = "42"
commitIndex = 1
```

Сохраняет на диск:
```
commit.json: {"commitIndex":1}
```

Вызывает `resolvePendingClients(1)`:
```
resolved = [PendingClient(commitLen=1)]  →  1 <= 1, подходит
```

Отвечает клиенту:
```json
{ "type": "CLIENT_PUT_RESP", "requestId": "req-1", "status": "OK" }
```

**Что было бы без term-проверки в commitLogEntries**: см. кейс 6 (Figure 8).

**Что было бы без persistLog перед ответом клиенту**: лидер ответил OK, упал. Запись потеряна. Клиент думает что данные сохранены — нет. Нарушение safety.

### Шаг 5 — следующий heartbeat доносит commit до node2/node3

```json
{ "type": "APPEND_ENTRIES", "term": 1, "leaderId": "node1",
  "prefixLen": 1, "prefixTerm": 1, "leaderCommit": 1, "suffix": [] }
```

node2 получает, видит `leaderCommit=1 > commitIndex=0`:
```
applyUpTo = min(1, 1) = 1
kv.apply("put x 42")
commitIndex = 1
```

node2 и node3 теперь тоже применили запись к KV.

---

## 4. Backtracking — фолловер отстал

### Начальное состояние (node1 — лидер, лог уже вырос)

| Нода   | log                                         | CI |
|--------|---------------------------------------------|----|
| node1  | [(1,"put a 1"),(1,"put b 2"),(1,"put c 3")] | 3  |
| node2  | [(1,"put a 1"),(1,"put b 2"),(1,"put c 3")] | 3  |
| node3  | [(1,"put a 1")]                             | 0  |

node3 была недоступна и пропустила записи 2 и 3.

### Шаг 1 — лидер пытается реплицировать node3

```
sentLength["node3"] = 3  (лидер думает что node3 в курсе)
prefixLen = 3
suffix    = []
```

Отправляет:
```json
{ "prefixLen": 3, "prefixTerm": 1, "leaderCommit": 3, "suffix": [] }
```

### Шаг 2 — node3 проверяет logOk

```
logOk = (raftLog.size=1 >= prefixLen=3)  →  false
```

Отвечает:
```json
{ "nodeId": "node3", "term": 1, "ack": 0, "success": false }
```

### Шаг 3 — лидер получает failure, делает backtrack

```
sentLength["node3"] = 3 > 0  →  sentLength["node3"] = 3 - 1 = 2
```

Повторяет `replicateLog(node3)`:
```
prefixLen = 2
suffix    = raftLog.drop(2) = [(1,"put c 3")]
prefixTerm = raftLog[1].term = 1
```

```json
{ "prefixLen": 2, "prefixTerm": 1, "leaderCommit": 3,
  "suffix": [{"term":1,"command":"put c 3"}] }
```

node3 проверяет:
```
logOk = (1 >= 2)  →  false
```

Снова failure → `sentLength["node3"] = 1`.

### Шаг 4 — третья попытка

```
prefixLen = 1
suffix    = [(1,"put b 2"),(1,"put c 3")]
prefixTerm = raftLog[0].term = 1
```

node3 проверяет:
```
logOk = (1 >= 1) && raftLog[0].term=1 == prefixTerm=1  →  true
```

`appendEntriesLocal(prefixLen=1, leaderCommit=3, suffix=[(1,"put b 2"),(1,"put c 3")])`:
```
firstConflict = null  (log[1..] пустой, нечего сравнивать)
newEntries = suffix.subList(1-1, 2) = [(1,"put b 2"),(1,"put c 3")]
```

Пишет оба на диск батчем, добавляет в память:
```
raftLog = [(1,"put a 1"),(1,"put b 2"),(1,"put c 3")]
```

`leaderCommit=3 > commitIndex=0`:
```
kv.apply("put b 2"), kv.apply("put c 3")
commitIndex = 3
```

Отвечает `ack=3, success=true`.

**Что было бы без backtracking**: лидер всегда слал бы пустой суффикс (ничего нового), node3 всегда отвечала бы failure, кластер никогда не синхронизировался бы.

---

## 5. Конфликт в логе — truncate

### Начальное состояние

Был лидер в term=1, упал. node2 стало лидером в term=2.

| Нода   | log                                | CI | T |
|--------|------------------------------------|----|---|
| node1  | [(1,"put a 1"),(1,"put b OLD")]    | 1  | 1 |
| node2  | [(1,"put a 1"),(2,"put b NEW")]    | 1  | 2 |
| node3  | [(1,"put a 1")]                    | 1  | 2 |

node1 пропустила запись лидера term=2, имеет незакоммиченную запись из term=1.

### Шаг 1 — node2 реплицирует node1

```
sentLength["node1"] = 2
prefixLen = 2, prefixTerm = raftLog[1].term = 2
suffix = []
```

node1 проверяет:
```
logOk = (2 >= 2) && raftLog[1].term=1 == prefixTerm=2  →  false
```

Failure → backtrack → `sentLength["node1"] = 1`.

### Шаг 2 — вторая попытка

```
prefixLen = 1, prefixTerm = 1, suffix = [(2,"put b NEW")]
```

node1 проверяет:
```
logOk = (2 >= 1) && raftLog[0].term=1 == prefixTerm=1  →  true
```

`appendEntriesLocal(prefixLen=1, suffix=[(2,"put b NEW")])`:
```
firstConflict:
  i=0: raftLog[1+0].term = raftLog[1].term = 1
       suffix[0].term = 2
       1 != 2  →  firstConflict = 0
cutAt = 1 + 0 = 1
```

Удаляет из памяти:
```
repeat(raftLog.size - cutAt = 2 - 1 = 1) { raftLog.removeAt(raftLog.size-1) }
raftLog = [(1,"put a 1")]
```

Обрезает файл:
```
truncateLog(1)  →  log.jsonl содержит только первую строку
```

Добавляет запись лидера:
```
raftLog = [(1,"put a 1"),(2,"put b NEW")]
log.jsonl: {"term":1,"command":"put a 1"}\n{"term":2,"command":"put b NEW"}\n
```

**Что было бы без truncate**: у node1 остался бы `(1,"put b OLD")`, у node2 `(2,"put b NEW")`. Разное состояние KV на нодах — нарушение safety (все закоммиченные записи должны совпадать).

**Важно**: `(1,"put b OLD")` не была закоммичена (CI=1, запись на позиции 2). Raft гарантирует что незакоммиченные записи можно безопасно выбрасывать.

---

## 6. Figure 8 — нельзя коммитить чужой term

### Ситуация (из paper, §5.4.2)

| Шаг | node1 (лидер T=2) | node2 | node3 | node4 | node5 |
|-----|-------------------|-------|-------|-------|-------|
| a)  | log=[(1,A),(2,B)] | [(1,A),(2,B)] | [(1,A)] | [(1,A)] | [(1,A)] |

node1 реплицировало B только на node2. Упало.

node5 стало лидером в term=3 (получило голоса от node3/node4/node5 — у них лог не хуже node5).

| Шаг | node1 | node2 | node3 | node4 | node5 (лидер T=3) |
|-----|-------|-------|-------|-------|-------------------|
| b)  | [(1,A),(2,B)] | [(1,A)] | [(1,A),(3,C)] | [(1,A),(3,C)] | [(1,A),(3,C)] |

node5 записало C и перетёрло B на node2/node3/node4. Потом node5 упало.

node1 поднялось, стало лидером term=4. Видит B у себя на позиции 2 (term=2). Пытается закоммитить B — получило ack от node2 (отреплицировало ему B обратно):

```
ackedLength: node1=2, node2=2  →  ackCount=2 >= majority=2
```

**Если разрешить коммит чужого term**: commitLogEntries коммитит B (term=2). Клиент получает OK. Потом node5 поднимается, имеет C на позиции 2 (term=3 > term=2 entry). node5 становится лидером (его лог up-to-date), перетирает B. **Закоммиченная запись потеряна.**

**Проверка в commitLogEntries**:
```kotlin
if (ackCount >= majority && raftLog[length - 1].term == currentTerm) {
```

`raftLog[1].term = 2 != currentTerm = 4` → коммит не происходит.

node1 сначала пишет D в своём term=4:
```
raftLog = [(1,A),(2,B),(4,D)]
```

Реплицирует D, получает majority → `raftLog[2].term = 4 == currentTerm = 4` → коммит. Заодно применяются все предыдущие записи включая B:
```
for i in 0..2: kv.apply(...)
commitIndex = 3
```

B закоммичена косвенно, через коммит D. Теперь node5 не сможет стать лидером — его лог устарел относительно node1 (у node1 есть term=4, у node5 только term=3).

---

## 7. Сетевой partition и восстановление

### Начальное состояние

Кластер 5 нод. node1 — лидер. Partition: {node1, node2} vs {node3, node4, node5}.

### В меньшинстве {node1, node2}

node1 пытается реплицировать:
```
ackedLength: node1=N, node2=N, node3=0, node4=0, node5=0
ackCount для любого length = 2 < majority=3
```

Коммит не происходит. Клиенты получают ответ только если уже закоммиченные данные (reads работают, writes зависают в pendingClients).

### В большинстве {node3, node4, node5}

Election timer у node3 срабатывает. node3 становится кандидатом term=2. node4 и node5 голосуют → node3 лидер.

| Нода  | T | role   |
|-------|---|--------|
| node1 | 1 | LEADER |
| node2 | 1 | FOLLOWER |
| node3 | 2 | LEADER |
| node4 | 2 | FOLLOWER |
| node5 | 2 | FOLLOWER |

Два лидера одновременно — это нормально! node1 в term=1, node3 в term=2. node1 не может ничего закоммитить (нет majority). node3 работает.

### Восстановление partition

node1 получает heartbeat от node3:
```json
{ "type": "APPEND_ENTRIES", "term": 2, "leaderId": "node3", ... }
```

`applyTermRule`: `msgTerm=2 > currentTerm=1` → `stepDown(2)`:
```
currentTerm = 2
votedFor = null
role = FOLLOWER
meta.json: {"currentTerm":2,"votedFor":null}
heartbeatTimer.stop()
```

node1 становится фолловером. Незакоммиченные записи (если были) будут перезаписаны через truncate при первом `AppendEntries` от node3.

**Что было бы без term-правила**: node1 продолжало бы считать себя лидером. Два лидера в одном term — могут закоммитить разные записи на одной позиции лога. Нарушение safety.

---

## 8. Краш лидера после записи на диск, до ответа клиенту

### Событие

node1 (лидер) выполняет `handleClientPut`:
```
1. entry = LogEntry(1, "put x 99")
2. raftLog.add(entry)          ✓
3. storage.appendLog(entry)    ✓  ← запись на диск
4. CRASH ← процесс падает здесь
```

Клиент не получил ответ.

### Восстановление

node1 поднимается. `start()` → `readAll()`:
```
raftLog = [(1,"put x 99")]   ← запись есть на диске
commitIndex = 0              ← не была закоммичена
```

Кто-то другой стал лидером за время пока node1 была недоступна. Новый лидер в term=2 реплицирует свой лог. node1 получает `AppendEntries`.

Два сценария:
- Новый лидер тоже имеет эту запись (была реплицирована до падения) → truncate не нужен, запись сохраняется, eventual коммит.
- Новый лидер не имеет этой записи (не была реплицирована) → truncate, запись теряется.

**Клиент**: не получил ответ → делает retry. Если запись закоммичена — повторная запись такой же команды даёт тот же результат (idempotent при одинаковом ключе). Если потеряна — retry успешен. В обоих случаях клиент добивается своего.

**Что было бы без log-before-reply**: лидер ответил OK, упал до записи на диск. При старте записи нет. Запись потеряна, клиент думает что сохранено. **Нарушение safety**.

---

## 9. Краш фолловера и восстановление

### Событие

node2 (фолловер) упала в произвольный момент.

### Состояние на диске при краше

Допустим, node2 успела записать 3 из 5 записей лидера:
```
log.jsonl: 3 строки
meta.json: {"currentTerm":2,"votedFor":null}
commit.json: {"commitIndex":2}
```

### Восстановление

`start()` → `readAll()`:
```
currentTerm = 2
raftLog = [(1,A),(1,B),(2,C)]   ← 3 записи
```

`readCommitIndex()` = 2. Применяет к KV:
```
kv.apply("A"), kv.apply("B")   ← только до commitIndex=2, не C
```

`commitIndex = 2`. Запускает election timer.

Получает heartbeat от лидера (term=2). Лидер видит что у node2 `sentLength["node2"]=3`, шлёт суффикс с позиции 3 (записи 4 и 5). node2 добавляет их, коммитит.

**Что было бы без commit.json**: node2 при старте имеет `commitIndex=0`, применяет все 3 записи заново к KV (это корректно — KV детерминирован). Просто медленнее при большом логе. Commit.json — оптимизация, не требование корректности.

---

## 10. Partial write — fsync on vs off

### fsync off — потеря при краше ОС

```
appendLogBatch([(1,A),(1,B),(1,C)])
→ записали в PageCache ОС
→ POWEROFF  ← ОС не сбросила буфер
→ при старте: log.jsonl пустой или обрезан
```

Записи потеряны несмотря на то что функция вернулась успешно. ОС держала данные в RAM-буфере.

### fsync on — гарантия

```
appendLogBatch([(1,A),(1,B),(1,C)])
→ записали в PageCache
→ FileChannel.force(true)  ← блокирует до физической записи на SSD
→ POWEROFF
→ при старте: log.jsonl содержит все 3 записи
```

**Цена**: каждый fsync ≈ 1–10ms на SSD, 5–20ms на HDD. При 1000 записей/сек — 1–20 секунд только на fsync. Именно поэтому `appendLogBatch` делает один fsync на весь суффикс, а не по одному на запись.

**Компромисс**: в учебном проекте `--fsync off` в тестах (в 10–100 раз быстрее), `--fsync on` в демо продакшн-сценариях.
