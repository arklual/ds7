# ds7 — Raft: Leader Election + Log Replication + Persistent State

Учебная реализация **in-memory key-value хранилища поверх Raft-кластера из 5 узлов**. Клиент шлёт `put key value` / `get key`; каждая запись проходит через реплицируемый журнал Raft. Лидера выбирает сам кластер (а не человек, как в ДЗ 2–5), журнал согласован и переживает падения процессов.

ТЗ — `hw.md`. Демо — `demo-scenario.md`. Бенчмарки и графики — `report.md`.

Стек: **Java 21** (компилируется в 21, рантайм может быть выше), **Spring Boot 3.4**, **Spring Shell 3.4**, чистый TCP + JSON Lines. Готовых RAFT-библиотек не используется — весь консенсус написан руками.

---

## Архитектура

Два типа процессов, оба — отдельные JVM, запускаются из одного fat-jar по первому аргументу-режиму (`node` | `cli`):

1. **Node** (`n1`…`n5`) — узел Raft и одновременно реплика KV. Держит persistent state в `<data-dir>/<id>/`. Слушает один TCP-порт; по полю `type` различает сообщения консенсуса (`REQUEST_VOTE`, `APPEND_ENTRIES`) и клиентские/админские.
2. **CLI** — отдельный процесс, **не участвует в консенсусе и не координатор**. Точка входа клиента и наблюдатель: находит лидера, шлёт `put/get`, опрашивает состояние, инъектирует отказы, порождает/убивает процессы узлов через `ProcessBuilder`, гоняет бенчмарки.

```
data/
  n1/  meta  log        # currentTerm+votedFor (meta), журнал команд (log)
  n2/  ...
  ...
  n1.out ...            # перенаправленный stdout узла (его логи), удобно для tail -f
```

Модули (пакеты `ru.arklual.ds7`):

```
Ds7Application            # точка входа: node | cli
common/    Args, JsonCodec, Ids
storage/   DurableState (интерфейс) + File/InMemory, LogEntry, PersistentState
network/   Message, MessageTypes, TcpServer, TcpClient, Transport(+Tcp),
           PeerTable/Peer, PartitionController, DelayController
node/      RaftNode (состояние+lock+роли+persist+apply+клиент), RaftConfig, Role,
           NodeHandler, NodeApplication, strategy/ (по одному @Component на тип сообщения)
election/  Election     — таймер выборов, RequestVote, подсчёт голосов
replication/ Replication — heartbeat, AppendEntries (logOk/усечение/дозапись/commit), backtrack
cli/       CliApplication, CliCommands, BenchCommands, NodeClient, ClusterLauncher, ClusterConfig
```

Слои не смешаны: persistence спрятана за интерфейсом `DurableState` (в тестах подменяется на `InMemoryDurableState`), сеть — за `Transport`, логика выборов и репликации — в своих пакетах, разделяемое состояние и единственный `ReentrantLock` — в `RaftNode`.

---

## Запуск

Собрать:
```bash
./mvnw package -DskipTests
```

Дальше — шесть терминалов (5 узлов + CLI). Peer-таблица фиксирована и одинакова у всех:

```bash
PEERS=n1=localhost:19001,n2=localhost:19002,n3=localhost:19003,n4=localhost:19004,n5=localhost:19005

# T1..T5 — узлы (каждый со своим --id, --port, общим --data-dir и --peers)
java -jar target/ds7-0.0.1-SNAPSHOT.jar node --id=n1 --port=19001 --data-dir=data --peers=$PEERS --fsync=on
java -jar target/ds7-0.0.1-SNAPSHOT.jar node --id=n2 --port=19002 --data-dir=data --peers=$PEERS --fsync=on
# ... n3:19003, n4:19004, n5:19005

# T6 — CLI (интерактивный REPL)
java -jar target/ds7-0.0.1-SNAPSHOT.jar cli --peers=$PEERS --data-dir=data --jar=target/ds7-0.0.1-SNAPSHOT.jar
```

Те же команды можно вызвать «одной строкой» (one-shot), передав их после опций CLI:
```bash
java -jar target/ds7-0.0.1-SNAPSHOT.jar cli --peers=$PEERS put x 1
```

Удобнее — поднять весь кластер из CLI: команда `startCluster` порождает 5 процессов узлов сама (через `ProcessBuilder`, тем же jar). CLI знает `--data-dir`, `--jar`, `--fsync`, диапазон таймаутов — этого достаточно для `startNode`/`killNode`.

Параметры узла: `--id --port --data-dir --peers` (обязательны), `--fsync on|off` (по умолчанию `on`), `--election-min/--election-max` (мс, по умолчанию 150/300), `--heartbeat` (50).

---

## CLI-команды

```
put <key> <value>              запись через Raft (CLI находит лидера и шлёт ему)
get <key>                      чтение с лидера
leader                         опросить все узлы: кто лидер и в каком term
status                         таблица: node, role, currentTerm, commitIndex, logLength
logDump [--node <id>]          журнал узла: index, term, command, committed (по умолчанию n1)

killNode <id>                  KILL -> узел делает System.exit (данные на диске остаются)
startNode <id>                 заново запустить процесс узла с тем же --data-dir
startCluster                   поднять все 5 узлов
partition <g1ids> <g2ids>      сетевое разделение: партиции g1 и g2 не слышат друг друга
healPartition                  снять все партиции
setDelay <id> <ms>             добавить sleep на исходящие RPC узла (окно под killNode)
setElectionTimeout <min> <max> сменить диапазон election timeout на всех узлах

bench --puts N --threads T [--read-ratio r] [--part X] [--scenario S]
benchFailover [--scenario S]
```

---

## Persistent state и инварианты log-before-reply

На диске у каждого узла — **только** три Raft-переменные: `currentTerm`, `votedFor`, `log[]`. `kv`, `commitIndex`, `lastApplied` **не** пишутся; они восстанавливаются replay'ем committed-префикса (его узел получает от лидера через `AppendEntries(leaderCommit)`).

Формат `<data-dir>/<id>/`:
```
meta   одна JSON-строка:  {"currentTerm":3,"votedFor":"n4"}
log    append-only JSON Lines, одна запись на строку:  {"term":3,"command":"put x 8"}
```
`meta` перезаписывается атомарно (tmp + `ATOMIC_MOVE`), `log` дописывается; усечение — атомарная перезапись. При `--fsync=on` каждая запись `force(true)` сбрасывается на диск **до** возврата из метода, плюс после `ATOMIC_MOVE`/создания файла дополнительно `force()` каталога (иначе rename/создание файла может не пережить потерю питания). `--fsync=off` — без `force()` (используется только в части C бенчмарка как «потолок без durability»).

Инварианты, проверяемые на защите через `tail -F data/<id>/log` параллельно с командами:
1. **`votedFor`/`currentTerm` записаны на диск до отправки `REQUEST_VOTE_RESP`** (и любого ответа, меняющего term). Иначе после рестарта узел проголосует дважды в одном term'е → два лидера. → `RaftNode.recordVote/observeTerm/becomeCandidate` зовут `store.saveMeta(...)` перед формированием ответа.
2. **Follower пишет `suffix` (и усечение) на диск до `success=true`.** → `RaftNode.appendCommand/truncateTo` (persist) вызываются в `appendEntriesLocal` *до* возврата ответа из `handleAppendEntries`.
3. **Лидер пишет новую запись на диск до рассылки `AppendEntries`.** → `handleClientPut` зовёт `appendCommand` (persist) внутри lock'а, и только после `unlock` запускает репликацию.

**Recovery** — отдельной команды нет. При старте процесс читает `meta`+`log`, ставит `role=FOLLOWER`, `commitIndex=lastApplied=0`, `kv={}`; committed-префикс доезжает от лидера. Срабатывает при перезапуске процесса с тем же `--data-dir`.

---

## Сетевой протокол

TCP, JSON Lines (1 JSON на строку, `\n`). Сообщения консенсуса — синхронный request/response по одному соединению: отправитель шлёт `REQUEST_VOTE`/`APPEND_ENTRIES` и читает парный `*_RESP` тем же сокетом (ответ обрабатывается колбэком транспорта). Поэтому `*_RESP` никогда не приходят на серверный хендлер как самостоятельные сообщения.

```json
{"type":"REQUEST_VOTE","term":3,"candidateId":"n4","lastLogIndex":47,"lastLogTerm":2}
{"type":"REQUEST_VOTE_RESP","nodeId":"n2","term":3,"voteGranted":true}
{"type":"APPEND_ENTRIES","term":3,"leaderId":"n1","prefixLen":4,"prefixTerm":3,
 "leaderCommit":4,"suffix":[{"term":3,"command":"put x 8"}]}
{"type":"APPEND_ENTRIES_RESP","nodeId":"n2","term":3,"ack":5,"success":true}
```
Соответствие именам оригинальной статьи: `prefixLen ↔ prevLogIndex`, `prefixTerm ↔ prevLogTerm`, `suffix ↔ entries[]`, `leaderCommit ↔ leaderCommit`. Все индексы — это **длины** (количество записей), а не 0-базовые индексы.

Клиентские/админские: `CLIENT_PUT`, `CLIENT_GET`, `LEADER_QUERY`, `STATUS_QUERY`, `LOG_DUMP`, `KILL`, `SET_PARTITION`, `HEAL`, `SET_DELAY`, `SET_ELECTION_TIMEOUT`. Ответ — `RESPONSE` с `status` (`OK|ERROR`), при `OK` — `value` (для GET) / `"committed"` (для PUT). Ошибки: `NOT_LEADER` (с `leaderHint`), `NO_LEADER`, `TIMEOUT`, `BAD_REQUEST`, `UNKNOWN_NODE`.

**Backtrack — быстрый (бонус):** при `success=false` follower возвращает `conflictTerm`/`conflictIndex`, и лидер откатывает `sentLength` сразу к границе term'а, а не по одной записи. Откат всегда строго уменьшает `sentLength` (не медленнее наивного `-1`) и безопасен: следующий `logOk` примет только настоящую точку совпадения (log-matching property).

---

## Семантика get

По умолчанию **читаем с лидера** (leader-read): `get` обслуживает только лидер из применённого `kv` (после `lastApplied`); follower на `get`/`put` отвечает `NOT_LEADER` с `leaderHint`, CLI перенаправляет запрос. Это осознанный trade-off: без дополнительного round-trip чтение не строго линеаризуемо относительно конкурентной смены лидера, но это допущено в ТЗ (§1, linearizable reads не требуется). Stale-чтение с follower'а не реализуем — по умолчанию читаем с лидера.

---

## Concurrency

Единственный `ReentrantLock` в `RaftNode` сериализует все мутации общего состояния (`currentTerm`, `votedFor`, `log`, `role`, `commitIndex`, `kv`, `sentLength`, `ackedLength`, `votesReceived`, `pendingPuts`). **Сетевой I/O никогда не делается под lock'ом**: хендлеры считают/меняют состояние под lock'ом, собирают что отправить, и шлют уже после `unlock` — отсюда нет дедлоков и блокировок на медленных пирах. Таймеры выборов и heartbeat'а, входящие RPC (пул потоков TCP-сервера) и колбэки ответов транспорта — все берут тот же lock. Таймауты стоят на каждом сетевом вызове (`TcpClient`). `put` ждёт коммита своей записи на `CompletableFuture`, который завершается из `commitTo` (OK) или при потере лидерства (`NOT_LEADER`), с таймаутом.

---

## Тесты

```bash
./mvnw test
```
`StorageTest` (meta/log roundtrip, recovery, усечение), `RaftCoreTest` (up-to-date голосование и единственный голос за term; follower: дозапись/коммит, отказ `logOk`, усечение конфликтующего хвоста; лидер: **оговорка про term** при коммите; recovery восстанавливает только persistent state), `Ds7ApplicationTests` (PeerTable, majority).

---

## Качество и корректность

Безопасные места алгоритма (election safety + up-to-date, оговорка про term при commit, усечение/дозапись AppendEntries, сходимость backtrack, log-before-reply, конкурентность) покрыты юнит-тестами и разобраны отдельно. Отдельно укреплены два места: directory-fsync после `ATOMIC_MOVE`/создания файла журнала (иначе durable-голос/запись терялись при потере питания) и чтение `currentLeader` под lock'ом на пути ответа `NOT_LEADER`.

---