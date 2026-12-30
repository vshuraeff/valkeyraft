# Сводка исследований

Сводка исследований, проведённых 2026-12-09, на которых основаны решения в [decisions.md](decisions.md). Пометка «не проверено» означает, что утверждение взято из памяти или вывода, а не из прочитанного источника. Даты — даты публикации или выпуска; «без даты» — на странице её нет, страница прочитана 2026-12-09.

Снимок на дату исследования. Версии, даты выпусков, даты последних коммитов и число звёзд в разделах 2–4 собраны запросами к crates.io и GitHub 2026-12-09 и при последующих правках документации заново не проверялись. Независимый обзор документации сверил с первоисточниками только описания Mencius, сертификации Galera и транзакций Redis.

## 1. Механика Galera

- **Оптимистичное выполнение.** Любой узел выполняет транзакцию локально; на `COMMIT` он собирает writeset (изменённые строки и первичные ключи) и рассылает его группе. Источник сертифицирует свой writeset так же, как остальные. [1], [2]
- **Полный порядок без лидера.** Порядок даёт слой EVS (gcomm): каждый отправитель нумерует свои сообщения, получатель сортирует по `(seq, индекс узла)`. Маркерного кольца (token) и выделенного секвенсора в исходниках 26.4.29 нет; утверждение о передаче токена со Stack Overflow исходниками опровергается. [14], [21]
- **Доставка SAFE.** Writeset доставляется только после того, как его получили **все** члены текущего вида. Отсюда «1 RTT» Galera — около 1 RTT до самого медленного члена вида, и отсюда же остановка записей при падении члена до смены вида. [14]
- **seqno/GTID.** Каждый узел сам увеличивает счётчик при доставке; порядок общий, поэтому номера совпадают. GTID = `UUID:seqno`. [18], [15]
- **Сертификация.** Writeset проверяется против writeset'ов с seqno в интервале `(last_seen_seqno, свой seqno)` по таблице типов ключей; конфликт учитывается только между разными узлами. Сертифицируются ключи записи, набор чтения не проверяется. [1], [14]
- **Brute-force abort.** Реплицированный writeset, наткнувшийся на блокировку локальной транзакции, откатывает её: применитель всегда побеждает. [17]
- **Jepsen (2026-03-16):** потерянные обновления и устаревшие чтения в здоровом кластере; Galera не ждёт фиксации на всех узлах перед ответом, а документация MariaDB, утверждающая обратное, ошибается. [13]
- **Применение.** Три монитора (local, apply, commit); параллельное применение по `depends_seqno`, порядок фиксации — по seqno. [2], [14]
- **Flow control.** Узел с очередью больше `gcs.fc_limit` рассылает PAUSE, при падении ниже `fc_limit * fc_factor` — RESUME; пропускная способность кластера ограничена самым медленным узлом. Значение `fc_limit` по умолчанию не проверено. [3]
- **IST/SST.** IST — догон недостающих writeset'ов из gcache донора (кольцевой буфер на диске); если их там нет — полный снимок SST. [4], [9]
- **Причинные чтения.** `wsrep_sync_wait` отправляет через группу причинное сообщение, получает последний упорядоченный seqno и ждёт его локального применения: около одного кругового обхода группы. При значении 0 Jepsen воспроизвёл устаревшие чтения. [10], [13], [20]
- **Primary component.** Новый компонент сохраняет кворум, только если сумма весов его членов больше половины веса предыдущего первичного компонента. Узел вне первичного компонента отказывает в обслуживании. garbd — голосующий член без данных. [5], [6], [8]

## 2. Крейты консенсуса для Rust (на 2026-12-09)

Данные crates.io и GitHub API, запросы 2026-12-09. «Последний коммит» — значение `pushed_at` GitHub.

| Крейт | Последняя версия (дата) | Последний коммит | Лицензия | Замечания |
|---|---|---|---|---|
| openraft | 0.10.2 (2026-11-30); 0.10.0 стабилен с 2026-11-10; 0.9.26 (2026-11-09) | 2026-12-09 | MIT OR Apache-2.0 | `rust-version = 1.88`, edition 2024, `cargo check` на 1.100.0 проходит; tokio по умолчанию; Multi-Raft в `openraft-multi` |
| raft (tikv raft-rs) | 0.7.0 (2023-03-07) | 2026-12-08 | Apache-2.0 | Только ядро консенсуса без ввода-вывода; с 0.7.0 выпусков нет |
| omnipaxos | 0.2.4 (2026-10-18) | 2026-10-24 | Apache-2.0 | Без ввода-вывода; снапшоты и бенчмарки не проверены |
| quepaxa | 0.10.1 (2026-12-04) | 2026-12-08 | MIT OR Apache-2.0 | API ещё меняется (0.7–0.10 за три недели), 3 звезды |
| async-raft | 0.6.1 (2021-05-19) | 2023-02-12 | MIT/Apache-2.0 | Устарел, предок openraft |
| little_raft | 0.2.0 (2022-01-08) | 2025-03-31 | MIT | Минимальный |
| raftify | 0.1.82 (2024-10-15) | 2024-10-28 | MIT/Apache-2.0 | По README «very experimental» |
| sorock (Multi-Raft) | 0.12.0 (2025-12-10) | 2026-05-27 | MIT | Не изучался подробно |
| synevi (Accord) | 0.1.0 (2024-09-04) | 2025-03-03 | MIT OR Apache-2.0 | Не развивается |

Без лидера: `epkv` (EPaxos, «experimental», последний коммит 2026-07-01), `evento-accord` 2.0.0-alpha.38 (2026-11-02), `trains-rust`/`trains-valkey` (только git). Реализации Tempo и Hermes на Rust не найдены. Вывод: зрелого крейта без лидера нет, поэтому ядро упорядочивания пишется самостоятельно. [R1]–[R12]

**openraft 0.10.2, важное для ValkeyRaft.** У ответчика записи два обратных вызова: `on_commit` (запись у кворума) и `on_complete` (применена на лидере). Позиция применения последователя есть только в его собственных метриках, поэтому «все применили N» пришлось бы собирать своим каналом. Опубликованные бенчмарки: пиковые 3,5 млн put/s — накладные расходы фреймворка в одном процессе; отчёт на реальном диске (2026-11-27): около 20 мс на дозапись с `F_FULLFSYNC` на macOS. [R2]–[R5]

**Исследование рекомендовало openraft =0.10.2**, при условии что пересылка на лидера допустима. Пользователь решил иначе: строгий мультимастер исключает лидера из пути записи, поэтому openraft остался кандидатом только для плоскости управления и эталоном задержки.

**Протоколы без лидера и с несколькими лидерами** (задержка записи с любой реплики):

| Протокол | Задержка | Замечания |
|---|---|---|
| Mencius (OSDI 2008) | Позиции заранее распределены по серверам (сервер 0 — экземпляры 0, 3, 6, …); клиент пишет через локальный сервер | Основа кольца слотов ValkeyRaft. Первая страница статьи прочитана 2026-12-09; цифры задержки из статьи не проверены [P1] |
| EPaxos (SOSP 2013) | 1 RTT до ближайшего быстрого кворума без конфликтов; при N = 3 и с конфликтами 1 RTT | Граф зависимостей; одинаковые ключи Redis всегда конфликтуют [P2] |
| Tempo (EuroSys 2021) | Быстрый путь 1 RTT до ближайшего кворума | Выполнение после стабилизации метки; реализации на Rust нет [P3] |
| CURP (NSDI 2019) | 1 RTT для коммутирующих операций | С мастером, не строгий мультимастер; реализован в Redis [P4] |
| Hermes (2020) | Координирует любая реплика, 1 RTT виден клиенту | Подтверждение от всех живых реплик [P5] |
| Accord (Cassandra CEP-15) | «Один круговой обход WAN в нормальных условиях» | Строгая сериализуемость [P6] |
| TRAINS (кольцо TOB) | Круг по кольцу для подтверждений и второй — для доставки | Стоимость растёт с N; на одиночном сообщении медленнее лидерского кворума по словам авторов [R9] |

## 3. Детерминизм Redis и Valkey

- **Отката нет.** Ошибка при выполнении внутри `EXEC` не останавливает остальные команды; `MULTI/EXEC` гарантирует только последовательное изолированное выполнение. [D8]
- **Собственная репликация детерминирована переписыванием.** Мастер выполняет команду и рассылает эффект: `EXPIRE`/`PEXPIRE`/`EXPIREAT` → `PEXPIREAT <абсолютное мс>` (или `DEL`/`UNLINK`, если срок прошёл); `SET`/`SETEX`/`PSETEX` с относительным сроком → `SET k v PXAT`; `SPOP` → `SREM`; блокирующие `BLPOP`/`BLMOVE`/`BZPOP*` → неблокирующие формы; у потоков `~` → `=` и явный ID. Несколько эффектов одной команды обёртываются в `MULTI/EXEC`. Прокси, который пересылает исходные команды на N независимых мастеров, всего этого лишается. [D9], [D10]
- **Скрипты** с Redis 7.0 реплицируются только эффектами; копирование текста скрипта удалено. Повторное выполнение текста с `TIME` или случайностью на N узлах расходится. [D6], [D7]
- **Истечение и вытеснение.** Мастер удаляет просроченные ключи лениво или активно и рассылает `DEL`/`UNLINK`; реплика сама ключи не удаляет. `DEBUG SET-ACTIVE-EXPIRE 0` выключает только фоновое истечение; `DEBUG SET-ALLOW-ACCESS-EXPIRED` есть в Redis 8.12.2, но не в Valkey 9.0.0. `maxmemory-policy` по умолчанию `noeviction`. [D1], [D9], [D10]
- **`import-mode` Valkey** (с 8.1.0) снимает эту проблему, что отчёт по Redis ещё не учитывал: в import-mode нет активного истечения и вытеснения, соединение с `CLIENT IMPORT-SOURCE ON` видит все ключи действительными, соединение без флага видит просроченные как отсутствующие, но не удаляет их, `EXPIREAT` в прошлом не удаляет ключ. Источник — исходники Valkey 9.0.0 (`expire.c`, `db.c`, `server.c`, `evict.c`), подтверждено пробой на 9.2.2 2026-12-09 (результаты — в разделе 2 decisions.md). [D10]
- **Флаги команд.** `may_replicate` скрыт в `COMMAND INFO`; команды с `MAY_REPLICATE` без `WRITE`: PFCOUNT, PUBLISH, SPUBLISH, EVAL, EVALSHA, FCALL — список зашивается в код. `nondeterministic_output` и `…_order` — подсказки (tips), а не флаги. Неполные key specs только у `SORT` и `MIGRATE`. [D2]–[D4], [D9]
- **Порядок обхода множеств** зависит от случайного сида хеширования процесса (`server.c`, `main`), поэтому одинаковое множество на разных узлах перечисляется в разном порядке. Отсюда нормализация `SPOP`: элементы выбирает не порядок обхода, а список кандидатов в записи и хеш с её сидом (раздел 4 decisions.md). [D10]
- **Дайджест.** `DEBUG DIGEST` и `DIGEST-VALUE` есть в Redis 7.2–8.0 и Valkey 8.0–9.0; дайджест учитывает только **наличие** срока (`"!!expire!!"`), не значение — сроки надо сравнивать отдельно через `PEXPIRETIME`. `enable-debug-command` задаётся только при запуске. [D9], [D10]
- **Маркер применения.** Встроенного примитива «применить один раз по номеру» нет; маркер внутри той же `MULTI/EXEC` — стандартный приём (средняя уверенность до пробы). [D9] ValkeyRaft в итоге выбрал другую схему: маркер `pending` перед пачкой и публикация маркера с проверочной копией после проверки всех ответов `EXEC` (P3 и A9 в decisions.md, раздел 7 [ARCHITECTURE.md](ARCHITECTURE.md)).
- **Версии на 2026-12-09.** Valkey: 9.2.2, 9.1.5, 9.0.9, 8.1.13, 8.0.14 (9.0.0 GA — 2025-10-21) [D11]. Крейты: `redis-protocol` 6.0.0 (2024-11-15), `redis` (redis-rs) 1.8.4 (2026-12-06), `bytes` 1.12.2 (2026-11-17) [D20].

## 4. Аналоги

| Система | Подход | Согласованность | Источник |
|---|---|---|---|
| RedisRaft | Модуль Redis с библиотекой Raft; все команды через лидера, остальные отвечают `-MOVED`; `MULTI` одной записью журнала; без `SELECT`, потоков, `WATCH`; истечение локальное («volatile keys may violate consistency») | Строгая, с лидером; по README не готов к промышленному использованию; последний push 2026-04-13 | [D13] |
| Redis Enterprise Active-Active (CRDB) | Проприетарный модуль с операционными CRDT: локальный шаг prepare даёт эффект, эффект рассылается всем; строки — LWW по часам, счётчики суммируются, множества — add-wins, у списков конкурентные pop могут вернуть один элемент дважды; при TTL побеждает самый длинный срок | Строгая итоговая согласованность (SEC), не линеаризуемость | [D14]–[D16] |
| KeyDB active-replica / multi-master | «Последняя операция побеждает» по меткам времени; при совпадении ключа на двух мастерах результат не определён | Итоговая согласованность; отчёты о потере данных (issue 210, 2020-07-08) | [D17], [D18] |
| trains-valkey | RESP-прокси для Valkey/Redis поверх кольцевой рассылки с полным порядком (TRAINS); реплицирует разрешённые эффекты (`SPOP` → `SREM`, `INCRBYFLOAT` → `SET`) | Полный порядок без лидера; круг по кольцу на подтверждения и второй на доставку; только git, 4 звезды, push 2026-08-12 | [R9] |
| Dragonfly | Только primary/replica; мультимастер не планируется (ответ сопровождающего 2024-12-23) | — | [D19] |

## 5. Пробы фазы 2 (2026-12-10, valkey/valkey:9.2.2)

Пробы для контракта фазы 2 (раздел 10 [decisions.md](decisions.md)). Каждый бэкенд запускался как в тестах: `docker run --platform linux/amd64 valkey/valkey:9.2.2 valkey-server --protected-mode no --save "" --appendonly no --maxmemory 0 --import-mode yes --databases 17 --enable-debug-command yes`; для проб WATCH без import-mode и для AUTH — те же флаги без последних трёх и с `--requirepass`. «Помеченное» соединение — с `CLIENT IMPORT-SOURCE ON`, записи на нём шли внутри `MULTI/EXEC`, как у применителя. Команды отправлялись inline-протоколом через `nc`, ответы записаны в сыром RESP. Сырые журналы проб остались вне репозитория; ниже — команды и результаты, на которые опираются решения. Отдельно: `INFO` сообщает `redis_version:7.2.4` рядом с `valkey_version:9.2.2`, а `redis.REDIS_VERSION` в Lua — "7.2.4".

**Lua и функции (B3).**
- Внутри `MULTI` на помеченном соединении разрешены `TIME`, `math.random` (без `math.randomseed` значения меняются от вызова к вызову; `math.randomseed(42)` даёт 0.74452500033403), `SRANDMEMBER`, `SPOP`, `RANDOMKEY`, `SMEMBERS`. Внутри одного `EXEC` `TIME` не меняется.
- Доступны `loadstring`, `load` (только с функцией), `rawget`, `rawset`, `setmetatable`, `getmetatable`, `_G`, `coroutine`, `string.dump`, `pcall`, `xpcall`, `bit`, `cjson`, `cmsgpack`, `struct`; от `os` есть только `os.clock`. Нет `dofile`, `require`, `setfenv`, `getfenv`, `debug`, `io`, `newproxy`, `loadfile`, `print` (`Script attempted to access nonexistent global variable`). Изменение `redis`, `_G`, `KEYS`, стандартных библиотек и метатаблиц даёт `Attempt to modify a readonly table`; локальные переменные присваиваются свободно. Глобаль `server` — та же таблица, что `redis`.
- Локальная тень `redis` в начале скрипта работает, но сама по себе песочницу не закрывает: исходный API остаётся достижим через глобальную таблицу, псевдоним `server`, метатаблицу тени и динамическую загрузку кода. Поэтому преамбула должна затенять каждую из этих точек входа (B3 в decisions.md).
- Флаги: запись под `no-writes` — `Write commands are not allowed from read-only scripts.`; `EVAL_RO` и `FCALL_RO` без `no-writes` — `Can not execute a script with write flag using *_ro command.`; `allow-oom`, `allow-stale`, `no-cluster`, `allow-cross-slot-keys` принимаются; обращение к ключу не из `KEYS` разрешено (standalone).
- `SCRIPT LOAD/FLUSH/EXISTS`, `FUNCTION LOAD/DELETE/FLUSH/RESTORE` ставятся в очередь и выполняются внутри `MULTI` на помеченном соединении; их ошибки — элементы ответа `EXEC`. Неизвестный sha в `EVALSHA` внутри `MULTI` — элемент `NOSCRIPT No matching script.`, неизвестная функция в `FCALL` — `ERR Function not found`, без `EXECABORT`.
- `FLUSHALL` и `FLUSHDB` не удаляют ни скрипты, ни функции; `SCRIPT FLUSH` не трогает функции, `FUNCTION FLUSH` — скрипты.
- Библиотека функций, которая при загрузке создаёт локальную обёртку-таблицу `redis`, загружается, и зарегистрированный обратный вызов видит обёртку. При загрузке доступны только `redis` и `server`; `redis.call` при загрузке — ошибка, присваивание `redis` — readonly.
- Относительный срок внутри скрипта на помеченном соединении считается от часов бэкенда (`PEXPIRETIME` = `TIME` + TTL). Ключ с `PEXPIREAT k 1` на помеченном соединении: `TTL` 0, `PTTL` 0, `EXISTS` 1 (в скрипте и вне его); на непомеченном — `-2` и `EXISTS` 0. `RANDOMKEY` на помеченном соединении вернул такой ключ.
- `PUBLISH` из скрипта внутри `MULTI` доставляется при `EXEC`.

**Pub/sub, отслеживание, CLIENT, MONITOR (B4, B5).**
- `PUBLISH` внутри `MULTI` на помеченном соединении доходит до подписчиков `SUBSCRIBE` и `PSUBSCRIBE` на других соединениях; элемент ответа `EXEC` — число получателей. `SPUBLISH` и `SSUBSCRIBE` работают на standalone-сервере.
- В RESP2 подписки и сообщения — массивы `*`, в RESP3 — push `>` с тем же содержимым. `UNSUBSCRIBE` без аргументов и без подписок: имя `$-1` (RESP2) или `_` (RESP3) и счётчик `:0`. Подписанное соединение RESP2 отвечает на `GET` ошибкой `ERR Can't execute 'get': only (P|S)SUBSCRIBE / (P|S)UNSUBSCRIBE / PING / QUIT / RESET are allowed in this context`; подписанное RESP3 выполняет любые команды. Ответы `PUBSUB` — плоские массивы в обоих протоколах.
- Запись в `MULTI/EXEC` на помеченном соединении посылает инвалидацию отслеживающему соединению: RESP3 `>2 invalidate *1 <ключ>`, через RESP2 `REDIRECT` — `message __redis__:invalidate *1 <ключ>`. `BCAST` — по одному push на совпавший префикс, ключи одной транзакции вместе. `FLUSHDB`/`FLUSHALL` — `>2 invalidate _` (RESP3) или `$-1` в теле сообщения (RESP2). С `NOLOOP` запись другого соединения инвалидирует; собственные записи отслеживающего соединения — нет.
- Наступление срока ключа и чтение просроченного ключа непомеченным соединением инвалидаций не дают; их дают только записи помеченного соединения (`DEL`, `DEL` или `EVAL` с `DEL` внутри `MULTI`, `PEXPIREAT`), в том числе для ключей с уже прошедшим сроком.
- `CLIENT LIST` — 35 полей; помеченное соединение показано с `flags=I`. `CLIENT CAPA bogus` — `+OK`. `CLIENT REPLY OFF` внутри `MULTI` — ошибка.
- `MONITOR`: одна простая строка на команду в обоих протоколах, `+<время> [<db> <ip:port>] "CMD" ...`; команды из `MULTI` видны при `EXEC`, `redis.call` из `EVAL` — как `[0 lua] "GET" "mk"`; неудачные команды не видны; аргументы `AUTH` — `(redacted)`.
- Не установлено: порядок push относительно ответа `EXEC` на другом сокете; доставка инвалидаций RESP2 без `REDIRECT`.

**Блокирующие команды (B2).**
- Тайм-аут всех блокирующих команд (`BLPOP`, `BRPOP`, `BLMOVE`, `BRPOPLPUSH`, `BLMPOP`, `BZPOPMIN`, `BZPOPMAX`, `BZMPOP`, `XREAD BLOCK`) — `*-1` в RESP2 и `_` в RESP3. `WAIT 0 100` и `WAIT 1 100` без реплик — `:0`.
- Внутри `MULTI` ни одна не блокирует; пустые ответы те же, кроме `BLMOVE` и `BRPOPLPUSH`: внутри `MULTI` в RESP2 они отвечают `$-1`.
- Ошибки аргументов: `ERR timeout is negative`; `ERR timeout is not a float or out of range` (у `XREAD BLOCK` — `not an integer or out of range`); дробный тайм-аут (0.5) принимается; 9223372036854775807 — `timeout is out of range`; `BLMPOP 0 0 k LEFT` — `ERR numkeys should be greater than 0`. `XREAD ... STREAMS s +` возвращает последнюю запись.

**AUTH и ACL (B6).**
- С `requirepass` до аутентификации работают только `RESET` (`+RESET`) и `QUIT`; остальное — `-NOAUTH Authentication required.`, `HELLO` без `AUTH` — `-NOAUTH HELLO must be called with the client already authenticated, otherwise the HELLO <proto> AUTH <user> <pass> option can be used to authenticate the client and select the RESP protocol version at the same time`. Неверный пароль или неизвестный пользователь — `-WRONGPASS invalid username-password pair or user is disabled.`; неудачный `AUTH` после успешного оставляет соединение аутентифицированным; `HELLO 3 AUTH default <пароль>` аутентифицирует и возвращает обычную карту `HELLO`. Без `requirepass`: `AUTH x` — `ERR AUTH <password> called without any password configured for the default user. Are you sure your configuration is correct?`, `AUTH default x` — `+OK`.
- `ACL SETUSER` и `ACL DELUSER` ставятся в очередь и выполняются внутри `MULTI` на помеченном соединении; пароли в форме `#<sha256>` и `!<sha256>` принимаются. Неверное правило — ошибка при `EXEC`, остальная транзакция выполняется, пользователь не меняется; неверная арность или неизвестная подкоманда `ACL` — ошибка при постановке в очередь и `EXECABORT`.
- Несколько `ACL SETUSER` подряд и `ACL SETUSER u reset` с теми же правилами дают ту же строку `ACL LIST`, что один вызов.
- `ACL DRYRUN` отвечает `+OK` или строкой с причиной; ошибка — только для неизвестного пользователя или команды и неверной арности.
- `AUTH` свободно переключает пользователя на одном соединении. Изменение ACL действует на открытое соединение со следующей команды; `off` его не разрывает; после `ACL DELUSER` соединение удалённого пользователя, по всей видимости, закрывается (вывод по отсутствию ответа, не по прямому наблюдению).
- Пользователи ACL переживают `FLUSHALL`, `FLUSHDB` и `DEBUG RELOAD`, но исчезают при перезапуске процесса с `save ""`.

**WATCH (B1).**
- Без import-mode: ключ с `PX 300`, наблюдаемый и истёкший до `EXEC`, прерывает транзакцию (`*-1`), в том числе если до `MULTI` было `GET`; ключ, истёкший до `WATCH`, не прерывает. `FLUSHDB` другой базы не прерывает; `FLUSHALL` и `SWAPDB 0 1` прерывают, только если ключ существует (в `SWAPDB` — в любой из двух баз); `DEL` отсутствующего ключа, `PERSIST` ключа без срока, неудачный `EXPIRE NX`, `EXPIRE`/`PERSIST` отсутствующего ключа не прерывают; `DEL`, `SET` того же значения, `EXPIRE`, `PERSIST` ключа со сроком, `PEXPIREAT` в прошлом и `EXPIRE 0` прерывают.
- `WATCH` внутри `MULTI` — `ERR Command 'watch' not allowed inside a transaction`, затем `EXECABORT`. `WATCH` и `UNWATCH` — `+OK`. `EXEC` или `DISCARD` без `MULTI` — ошибка, наблюдения остаются; `MULTI` … `DISCARD` и `UNWATCH` их снимают.
- С import-mode (наблюдает непомеченное соединение, сроки ставит помеченное): живой ключ, срок которого прошёл, прерывает `EXEC` и без обращений; ключ, срок которого прошёл до `WATCH`, не прерывает; `DEL` такого ключа помеченным соединением не прерывает, `SET` — прерывает.
- Независимая проба (две RESP2-сессии): повторный `WATCH` сохраняет первое наблюдение; `SET a 2 NX` с ответом nil не прерывает; `COPY src a DB 1` при наблюдении за `a` в базе 1 прерывает.

**Команды path-hash (B7).** Все двенадцать команд (`PHSET`, `PHMSET`, `PHDEL`, `PHPATHDEL`, `PHGET`, `PHGETALL`, `PHMGET`, `PHPATHCOUNT`, `PHPATHEXISTS`, `PHPATHSCAN`, `PHPREFIXES`, `PHSCAN`) есть (группа `@pathhash`, с 9.2.0); параметров срока у них нет, `PEXPIRE` на ключе работает. Одна и та же последовательность записей на двух свежих бэкендах через помеченное соединение дала равные `DEBUG DIGEST`, `DEBUG DIGEST-VALUE` и ответы чтений.

Пробы команд path-hash (2026-12-11, valkey/valkey:9.2.2, исходник `src/t_path_hash.c` тега 9.2.2):
- Арность и ключи: `PHSET key path [FNX|FXX] FIELDS n field value ...` (−7), `PHMSET key path FIELDS n field value ... [path FIELDS ...]` (−7), `PHDEL key path [field ...]` (−3), `PHPATHDEL key path [WITHSUBPATHS]` (−3); ключ один, аргумент 1. Флаги `PHSET` и `PHMSET` — `write denyoom fast`, `PHDEL` и `PHPATHDEL` — `write`.
- Ответы одинаковы в RESP2 и RESP3, кроме nil: `PHSET` и `PHMSET` — `+OK`; `PHSET` с невыполненным `FNX` или `FXX` ничего не пишет и отвечает `$-1` (RESP2) или `_` (RESP3); `PHDEL` без полей — 1 или 0, с полями — число удалённых полей; `PHPATHDEL` — число удалённых путей. `FNX` и `FXX` проверяются для всех полей до записи; повтор поля или пути разрешён, остаётся последнее значение.
- Ошибки: `ERR syntax error` (оба условия сразу, неверное число пар, лишний аргумент), `ERR value is out of range, value must between 1 and 9223372036854775807` (`FIELDS 0`), `ERR value is not an integer or out of range`; их valkey проверяет до поиска ключа, затем `WRONGTYPE`. Команда с ошибкой не пишет ничего, `PHMSET` с ошибкой во второй группе тоже.
- Пустые и двоичные путь, поле и значение принимаются (проверено значение 6 МиБ и `PHMSET` с 20 000 путей). С последним полем уходит путь, с последним путём — ключ вместе со сроком; запись в живой ключ срок сохраняет. `TYPE` и `OBJECT ENCODING` — `pathhash`.
- Детерминизм: случайные последовательности (семь зёрен, по 6000 команд: четыре записи со всеми формами и ошибками, `RENAME`, `COPY`, `MOVE`, `DUMP` и `RESTORE`, `PEXPIREAT`, другие типы) на трёх бэкендах, один из них с `hash-max-listpack-entries 2`, `hash-max-listpack-value 8` и `activerehashing no`, дали равные ответы, `DEBUG DIGEST`, `PEXPIRETIME` и содержимое. То же при повторе внутри `MULTI` на 2,6 и 5,2 с позже, после `DEBUG RELOAD`, перезапуска контейнера с RDB (одно зерно) и загрузки AOF, переписанного без RDB-преамбулы (`DEBUG LOADAOF`, отдельный набор ключей). В коде записей нет обращений к часам, генератору случайных чисел и конфигурации; предел listpack меняет только кодировку.
- `DEBUG DIGEST` различает ключ, путь, поле и значение и не зависит от порядка вставки.
- От процесса зависят только чтения: у пути с 600 полями порядок полей в `PHGETALL` и байты `DUMP` различались даже у двух бэкендов с одинаковыми настройками и историей, у путей с 3 полями совпадали при любых пределах listpack, в порядке вставки. Вероятная причина — зерно хеша процесса в хеш-таблице (вывод, кодировку данных пути valkey не показывает); порядок `PHSCAN` не проверялся.
- Загрузка RDB отбрасывает ключи любого типа с прошедшим сроком и при `import-mode yes` (проверено `DEBUG RELOAD` на строке и path-hash), поэтому сравнивать `DEBUG DIGEST` после загрузки можно только без таких ключей.

**Фоновый reap (B8).** `SCAN` и `KEYS` на помеченном соединении перечисляют ключи с прошедшим сроком, на непомеченном — нет. `DBSIZE` и `INFO keyspace` учитывают их на обоих видах соединений, пока помеченное соединение их не удалит.

**Загрузка данных с диска (2026-12-10 и 2026-12-11).** `import-mode yes`; строка и хеши со сроком одного поля, перезапуск после срока.

| откуда процесс взял данные | ключ остался | поля остались | счётчики `rdb_last_load_keys_expired` / `_loaded` | `aof_enabled` |
|---|---|---|---|---|
| RDB | нет | нет | 1 / 2 | 0 |
| AOF, переписан до срока, с RDB-преамбулой | да | да | 0 / 4 | 1 |
| AOF, переписан после срока, с преамбулой | да | да | 0 / 4 | 1 |
| AOF, переписан до срока, без преамбулы | да | да | 0 / 0 | 1 |
| AOF, переписан после срока, без преамбулы | да | **нет** (поле и целый хеш из одного поля) | 0 / 0 | 1 |
| RDB, затем `CONFIG SET appendonly yes` | нет | нет | 1 / 2 | 1 |

- `rdb_last_load_keys_expired` считает только целые ключи; потерянные поля не видны ни в одном счётчике. Источник загрузки `INFO` не называет. Счётчик живёт до следующей загрузки или перезапуска, `FLUSHALL`, `SAVE` и `CONFIG RESETSTAT` его не сбрасывают.
- RDB загружается при старте и с `save ""`: хватило одного ручного `SAVE`.
- `run_id` новый у каждого процесса и не меняется при `DEBUG RELOAD`. `DEBUG RELOAD` теряет истёкшие ключи и поля так же, как перезапуск с RDB; первый дал счётчики 1 / 2, второй подряд — 0 / 2, хотя данных уже не было. Надёжного признака такой перезагрузки в `INFO` нет. `DEBUG LOADAOF` (AOF без преамбулы, переписан после срока) и `REPLICAOF` другого сервера с последующим `REPLICAOF NO ONE` тоже меняют данные, а `run_id` оставляют прежним.
- Срок поля приходит в репликацию только внутри `RESTORE` (байт типа 22 вместо 16). `RESTORE` после срока поле сохраняет, помеченное соединение его видит, `HINCRBY` срок не меняет, непомеченное чтение поле скрывает. `DEBUG DIGEST-VALUE` со сроком поля и без него одинаков.
- Значение в db 16 меняет `DEBUG DIGEST`.

**ACL, пробы (2026-12-10, valkey/valkey:9.2.2).**
- Появились ACL SETROLE, DELROLE, GETROLE, ROLES и DIGEST; у пользователя есть права на базы (`resetdbs db=N`, `alldbs`, поле `databases` в GETUSER). Правило `role=` заменяет прежние роли, `resetroles` их снимает, DELROLE назначенной роли отклоняется. DIGEST valkey — не sha256 текста LIST.
- ACL DRYRUN выполняется в выбранной базе соединения. Ограничения SORT по шаблонам BY и GET (`BY/GET option of SORT denied due to insufficient ACL permissions.`) DRYRUN не видит.
- `ACL DELUSER default` отклоняется; DELUSER закрывает соединения удалённого пользователя, а `off`, `resetpass` и `-@all` — нет.
- Пользователи ACL не переживают перезапуск; db 16 после SAVE переживает.
- AUTH, HELLO … AUTH, HELLO в любой форме и чтения ACL внутри MULTI ставятся в очередь и выполняются при EXEC; элементы после HELLO кодируются в новом протоколе. Изменение ACL между MULTI и EXEC даёт поэлементный NOPERM, транзакция не отменяется.
- Объект записи ACL LOG для неудачного AUTH — имя команды как набрано; ACL LOG без числа возвращает 10 записей.

## Источники

**Galera**

1. https://mariadb.com/docs/galera-cluster/galera-architecture/certification-based-replication — сертификация (без даты)
2. https://mariadb.com/docs/galera-cluster/about-galera-replication — wsrep API, применители, групповая фиксация (без даты)
3. https://mariadb.com/docs/galera-cluster/galera-management/performance-tuning/flow-control-in-galera-cluster — flow control (без даты)
4. https://mariadb.com/docs/galera-cluster/high-availability/rapid-node-recovery-with-ist-and-the-gcache — IST и gcache (без даты)
5. https://mariadb.com/docs/galera-cluster/galera-architecture/quorum-control-with-weighted-votes — кворум, `pc.weight` (без даты)
6. https://mariadb.com/docs/galera-cluster/galera-management/configuration/galera-arbitrator-daemon-garbd — garbd (без даты)
8. https://mariadb.com/docs/galera-cluster/reference/mariadb-galera-cluster-known-limitations — ограничения (без даты)
9. https://mariadb.com/docs/galera-cluster/reference/wsrep-variable-details/wsrep_provider_options — параметры провайдера (без даты)
10. https://mariadb.com/docs/galera-cluster/reference/galera-cluster-system-variables — `wsrep_sync_wait` (без даты, только фрагмент поиска)
13. https://jepsen.io/analyses/mariadb-galera-cluster-12.1.2 — анализ Jepsen (2026-03-16)
14. https://mirror.math.princeton.edu/pub/mariadb/mariadb-13.1.2/galera-26.4.29/src/galera-26.4.29.tar.gz — исходники Galera 26.4.29 (листинг 2026-11-19)
15. https://raw.githubusercontent.com/codership/wsrep-API/eab2d5d5a31672c0b7d116ef1629ff18392fd7d0/wsrep_api.h — заголовок wsrep API
17. https://www.percona.com/blog/understanding-multi-node-writing-conflict-metrics-in-percona-xtradb-cluster-and-galera/ — отказы сертификации и BF abort (2012-11-20)
18. https://www.percona.com/blog/sequence-numbers-seqno-percona-xtradb-cluster/ — seqno (2017-12-14, только фрагмент поиска)
20. https://github.com/MariaDB/server/commit/e6e026ae51 — бит 8 `wsrep_sync_wait` (2017-11-29)
21. https://stackoverflow.com/questions/47248042/how-galera-cluster-guarantees-consistency — утверждение о токене, опровергнутое исходниками

**Rust и протоколы**

- [R1] https://crates.io/api/v1/crates/openraft и аналогичные точки для остальных крейтов (запросы 2026-12-09)
- [R2] https://github.com/databendlabs/openraft, тег v0.10.2 (2026-11-30): `Cargo.toml`, `README.md`, `change-log/v0.10.0.md` (2026-11-10), `v0.10.1.md` (2026-11-19), `v0.10.2.md`
- [R3] openraft: `openraft/src/docs/upgrade_guide/upgrade-v09-v10.md`, `openraft/src/docs/features.md` (v0.10.2)
- [R4] openraft: `openraft/src/raft/responder/mod.rs`, `openraft/src/metrics/wait.rs`, `openraft/src/docs/protocol/read.md` (v0.10.2)
- [R5] openraft: `benchmarks/minimal/README.md`, `benchmarks/reports/2026-11-17-v0.10.0-vs-main/report-full.md`
- [R6] https://github.com/tikv/raft-rs (коммиты до 2026-12-08)
- [R7] https://github.com/haraldng/omnipaxos (2026-10-24)
- [R8] https://github.com/dyxushuai/quepaxa (push 2026-12-08)
- [R9] https://github.com/yeychenne/trains-valkey (push 2026-08-12), https://github.com/yeychenne/trains-rust (push 2026-06-25), включая `docs/paper-benchmarks.md`
- [R10] https://github.com/Nugine/epkv (push 2026-07-01), https://github.com/arunaengine/synevi (push 2025-03-03)
- [R11] https://github.com/xline-kv/Xline (push 2026-12-04), `crates/curp/Cargo.toml`
- [R12] https://github.com/tancehao/ConstDB (2023-05) — хранилище CRDT с протоколом Redis
- [P1] https://www.usenix.org/legacy/event/osdi08/tech/full_papers/mao/mao.pdf — Mao, Junqueira, Marzullo. Mencius: Building Efficient Replicated State Machines for WANs. OSDI 2008
- [P2] https://sigops.org/s/conferences/sosp/2013/papers/p358-moraru.pdf — EPaxos, SOSP 2013-11-03
- [P3] https://vitorenes.org/publication/enes-tempo/enes-tempo.pdf — Tempo, EuroSys 2021-04-21
- [P4] https://www.usenix.org/system/files/nsdi19-park.pdf — CURP, NSDI 2019
- [P5] https://arxiv.org/abs/2001.09804 — Hermes (2020-01-27)
- [P6] https://cwiki.apache.org/confluence/spaces/CASSANDRA/pages/188744725/CEP-15+General+Purpose+Transactions — Accord (без даты)

**Redis и Valkey**

- [D1] https://redis.io/docs/latest/operate/oss_and_stack/management/replication/ — репликация, истечение как `DEL` (без даты)
- [D2] https://redis.io/docs/latest/develop/reference/key-specs/ — key specs (без даты)
- [D3] https://redis.io/docs/latest/develop/reference/command-tips/ — подсказки команд (без даты)
- [D4] https://redis.io/docs/latest/commands/command/ — формат ответа `COMMAND` (без даты)
- [D6] https://redis.io/docs/latest/develop/programmability/eval-intro/ — история репликации скриптов (без даты)
- [D7] https://redis.io/docs/latest/develop/programmability/lua-api/ — Lua API (без даты)
- [D8] https://redis.io/docs/latest/develop/using-commands/transactions/ — транзакции, отсутствие отката (без даты)
- [D9] https://github.com/redis/redis — ветка `unstable` (push 2026-12-08), теги 7.2.0, 7.4.0, 8.0.0, 8.12.2
- [D10] https://github.com/valkey-io/valkey — ветка `unstable` (push 2026-12-09), теги 8.0.0, 9.0.0; `expire.c` на 9.2.2
- [D11] https://github.com/valkey-io/valkey/releases/tag/9.0.0 — Valkey 9.0.0 GA (2025-10-21)
- [D13] https://github.com/RedisLabs/redisraft — README и `docs/`, ветка `master`, push 2026-04-13
- [D14] https://redis.io/active-active/ — архитектура CRDB (без даты)
- [D15] https://redis.io/docs/latest/operate/rs/databases/active-active/develop/data-types/strings/ и соседние страницы по типам данных (без даты)
- [D16] https://redis.io/docs/latest/operate/rs/7.22/databases/active-active/develop/develop-for-aa/ — истечение в Active-Active (без даты)
- [D17] https://github.com/Snapchat/KeyDB-docs/blob/master/docs/multi-master.md, https://docs.keydb.dev/docs/active-rep/ (без даты)
- [D18] https://github.com/Snapchat/KeyDB/issues/307 (2021-04-26), https://github.com/JohnSully/KeyDB/issues/210 (2020-07-08)
- [D19] https://github.com/dragonflydb/dragonfly/discussions/1498 (ответ 2024-12-23)
- [D20] https://crates.io/api/v1/crates/redis-protocol, `redis`, `bytes` (запросы 2026-12-09)

Номера сохраняют нумерацию исходных отчётов, поэтому в списках есть пропуски.
