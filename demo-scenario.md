# demo-scenario.md — 5 обязательных сценариев

Копируемые пошаговые команды. Все они идут через **CLI** (`cli ...`). Сначала задаём общие переменные и поднимаем кластер.

## Подготовка

```bash
cd ds7
./mvnw package -DskipTests

export JAR=target/ds7-0.0.1-SNAPSHOT.jar
export PEERS=n1=localhost:19001,n2=localhost:19002,n3=localhost:19003,n4=localhost:19004,n5=localhost:19005

# Поднять все 5 узлов одной командой (CLI порождает процессы через ProcessBuilder).
# Логи каждого узла -> data/<id>.out ; persistent state -> data/<id>/{meta,log}
java -jar $JAR cli --peers=$PEERS --jar=$JAR --data-dir=data startCluster
```

Дальше каждую команду удобно слать one-shot'ом. Заведём шорткат:
```bash
cli() { java -jar "$JAR" cli --peers="$PEERS" --jar="$JAR" --data-dir=data "$@"; }
```
(или запустить интерактивный REPL: `java -jar $JAR cli --peers=$PEERS --jar=$JAR --data-dir=data` и вводить команды без `cli`.)

Полезно во втором терминале следить за журналом узла и проверять инвариант log-before-reply:
```bash
tail -F data/n1/log
```

---

## Сценарий 1 — Нормальная работа

```bash
cli leader                 # один лидер в одном term (подождать ~1 c после старта)
cli put x 1
cli put y 2
cli get x                  # => x = 1
cli status                 # у всех 5 узлов одинаковые commitIndex и logLength
cli logDump --node n1
cli logDump --node n3      # совпадает с n1
```
Ожидаем: `leader` показывает ровно одного лидера; после двух `put` у всех узлов `commitIndex=2`, `logLength=2`; журналы n1 и n3 идентичны; `get x` возвращает `1`.

---

## Сценарий 2 — Падение лидера

```bash
cli leader                 # допустим, лидер n2
cli killNode n2            # n2 делает System.exit, persistent state остаётся на диске
sleep 3
cli leader                 # новый лидер, term БОЛЬШЕ прежнего
cli put z 9                # проходит через нового лидера
cli startNode n2           # n2 поднимается с тем же --data-dir
sleep 4
cli status                 # n2 снова видит общий commitIndex
cli logDump --node n2      # пропущенная запись (put z 9) доехала через AppendEntries
cli get z                  # => z = 9
```
Ожидаем: оставшиеся 4 узла проводят выборы, лидер в большем term; `put z 9` коммитится; перезапущенный n2 догоняет журнал (видно `put z 9` в его `logDump`) и сходится по `commitIndex`.

---

## Сценарий 3 — Split vote / разделение кворума

```bash
cli leader                                # запомнить текущего лидера и term
cli partition n1,n2 n3,n4,n5              # меньшая группа {n1,n2} | большая {n3,n4,n5}
sleep 3

cli status                                # видно две группы
# Меньшая группа (2 < 3) НЕ может выбрать лидера — её кандидаты бесконечно растят term:
java -jar $JAR cli --peers=$PEERS --jar=$JAR --data-dir=data logDump --node n1   # n1/n2 = CANDIDATE, term всё растёт
# put через узел меньшинства -> NO_LEADER/TIMEOUT (CLI сам ходит к лидеру, поэтому проверяем напрямую статусом)
cli leader                                # лидер только в большой группе {n3,n4,n5}
cli put big 1                             # обслуживается большой группой (через её лидера)

cli healPartition                         # снять разделение
sleep 3
cli leader                                # один лидер на весь кластер
cli status                                # отставшая группа приняла лидера с бо́льшим term, журналы выровнялись
cli get big                               # => big = 1 (доехало до n1,n2)
```
Ожидаем: меньшинство `{n1,n2}` лидера не выбирает (2 < 3), их term растёт без победы; большинство `{n3,n4,n5}` выбирает лидера и обслуживает `put`; после `healPartition` кластер сходится в единый term, `status` снова единый.

> Замечание: CLI всегда находит и шлёт запрос лидеру, поэтому `put` из «меньшинства» обслужит лидер большинства. Чтобы увидеть `NO_LEADER`, смотрите `status`/`logDump` узлов меньшинства (роль CANDIDATE, нарастающий term) — у них лидера нет.

---

## Сценарий 4 — Расходящийся журнал

```bash
cli leader                                # допустим, лидер n1
cli setDelay n1 4000                      # тормозим исходящие RPC лидера на 4 c
cli logDump --node n2                      # снимок ДО (длины журналов follower'ов)
cli logDump --node n3

# в фоне шлём put и тут же, в окне задержки, убиваем лидера:
( cli put a 1 & )                         # лидер начинает медленную репликацию
sleep 1
cli killNode n1                           # убиваем лидера в середине репликации
sleep 4
cli leader                                # избран новый лидер
cli logDump --node n2                      # ПОСЛЕ: у follower'ов журналы могли разойтись по длине
cli logDump --node n3
cli status                                # новый лидер делает backtrack, усекает конфликтующие хвосты
cli startNode n1                          # вернуть n1; он усечёт свой расходящийся хвост и догонит
sleep 4
cli status                                # все журналы согласованы
cli logDump --node n1
```
Ожидаем: из-за задержки часть follower'ов получила запись, часть — нет; после смерти лидера новый лидер через `sentLength`-backtrack доходит до общего префикса, усекает конфликтующие хвосты и приводит журналы к единому виду. **Усечённые записи никогда не были committed** (они не достигали majority при старом лидере).

---

## Сценарий 5 — Параллель с Paxos (концептуально, без кода)

После любого из сценариев 1–4 показать `logDump`/`status` и объяснить соответствие (план объяснения, полный разбор — устно):

- **Фаза «кворума обещаний»** ↔ `RequestVote` + majority + up-to-date check. Кандидат с `(lastLogTerm, lastLogIndex)` ≈ Proposer с номером `n`; up-to-date check ≈ выбор Acceptor'ом значения с `max n_a` (новый лидер обязан содержать все уже выбранные значения). Голос ≈ Promise: проголосовав за term, узел больше не голосует в нём ни за кого — как Acceptor, обещавший не принимать предложения < n.
- **Фаза «принятия»** ↔ `AppendEntries` + commit. Лидер навязывает свой журнал сверху вниз (Accept!); запись, подтверждённая majority и принадлежащая текущему term'у, фиксируется (Accepted/chosen).
- **committed ↔ chosen.** Пересечение любых двух большинств (`Q_commit ∩ Q_vote ≠ ∅`) + up-to-date check ⇒ новый лидер не теряет ни одной committed-записи (Leader Completeness). Оговорка про term ≈ запрет «выбрать» заново значение из старого раунда: запись прошлого term'а фиксируется только транзитом, вместе с записью текущего term'а.

---

## Уборка

```bash
cli killNode n1; cli killNode n2; cli killNode n3; cli killNode n4; cli killNode n5
# или:
pkill -f "ds7-0.0.1-SNAPSHOT.jar node"
```
