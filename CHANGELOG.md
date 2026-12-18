## 2026.12.18-049
- **Мини-журнал: порядок пары при флипе под хронологию «новое сверху»:** в пределах одной секунды открытие (позже) идёт ВЫШЕ, закрытие (раньше) — НИЖЕ, как и соседние записи (новые сверху). Чтение снизу вверх: …close → open — как в реальности. `_op_lines` возвращает [open, close].
## 2026.12.18-048
- **Флип в мини-журнале = две строки + починен множитель smart-inc баров:** (1) Запись флипа получает поле `closeQty/closeUnit` из полного request (closeOpposite.qty / targetDirectionCloseInitialQty — в details JSON обрезался до260 символов). Мини-журнал (`_op_lines`) разворачивает флип в две строки: `close35.892c` (фактическое закрытие, **контракты**) и `2s·as_05 4u` (новое открытие, **USDT**) — как и просили; close-only записи без изменений; старые строки retroactively не переписываются. (2) **Корень «открыло qty вместо qty×бары»**: ежедневная пересборка (`reconcile_exchange_fills`) удаляла ВСЕ fills, включая WHR-origin — а счётчик баров намеренно игнорирует `exchange-sync:` → история пуста → `bars=None` → множитель×1. Фикс: пересборка удаляет только `signal_id LIKE 'exchange-sync:%'`, WHR-филлы сохраняет, лоты пересобирает replay'ем всех fills символа в хронологии (epoch-sort из-за смешанных tz). Проверка на газе: WHR-филлы4 сохранены, лоты=бирже OK, bars=2 → ×2 снова живой.
## 2026.12.16-047
- **Flip-гейт: общий итог сделки по5 переключателям в Settings:** итоговый PnL для keep/close теперь считается по ВСЕЙ сделке, а не только по остатку позиции, и каждый компонент включается отдельным флагом (Settings → common): (1) **комиссии** — все уплаченные с открытия позиции (income TRADING_FEE, фолбэк: оценка entry qty×rate) + оценка будущего выхода остатка; (2) **фандинг убыточный** (on); (3) **фандинг прибыльный** (off); (4) **частичные фиксации (убыток)** — NEW, REALIZED_PNL с открытия, убыточная часть (on); (5) **частичные фиксации (прибыль)** — NEW, прибыльная часть (on). Источник фиксаций/комиссий — локальный income-журнал (`flip_income_components`, раздельные записи REALIZED_PNL/TRADING_FEE/FUNDING_FEE, без ламп-сумм; нет данных → legacy-оценка). Кейс: частичное закрытие шорта с убытком теперь входит в finalPnl при лонг-сигнале → гейт решает по общему итогу. Матрица флагов покрыта тестами; в journal `flipPnl=` добавлены `realizedFixes`/`paidFees`.
## 2026.12.16-046
- **Реконсиляция сделок на странице аналитики + ежедневный полный синк:** (1) Кнопки на effectiveness: **«Перечитать сделки с биржи»** — фоновый полный re-read fills bingx → wipe+reimport лотов через штатный импорт (чанки7д, rate-limit-safe, guard: пустые fills не трогают; биржа FLAT → stale-лоты снимаются; сверка лотов с позицией в отчёте, поллинг статуса каждые4с) + **«Сверить лоты с биржей»** — read-only OK/MISMATCH по символам. (2) `full_exchange_resync` (analytics): fills→лоты + income (REALIZED_PNL/TRADING_FEE/FUNDING_FEE) по символам с лотами/позицией. (3) **Ежедневный** фоновый контроль: поток раз в час проверяет возраст последнего успешного синка; ≥22ч / никогда / после простоя → прогон сразу; FAILED/SKIP-fetch не помечают успех → почасовой ретрай, пока история биржи (~7д) покрывает пропуск. Итог в journal `kind=daily-resync`. Клиентский CLI `reconcile_open_lots.py` — тонкая обёртка того же ядра. Прогон: SP500/AMD=бирже точно, SPY/SOL/XAUT stale→сняты, первый daily-resync ok.
## 2026.12.16-045
- **Flip-close гейт: честные комиссии + цифры расчёта в журнале + пересборка лотов с биржи:** (1) **A**: `flip_entry_fees_est` — entry-fee для keep/close-гейта теперь считается по ТЕКУЩЕЙ позиции (`qty × entry × ставка`), а не `SUM(open_lots)` — протухшие лоты (не погашенные закрытия: газ0.685 при позиции35 usdt) делали finalPnl всегда <0 и прибыльный лонг не закрывался шорт-сигналами. Газ-кейс: entry0.0175 → finalPnl +0.158 → CLOSE. (2) **Журнал**: в webhook-destination добавлены `flipPnl=final:... net:... upnl:... entry:... exit:... funding:...` + `keepReason=...` — видно расчёт решения каждый раз. (3) **B**: `scripts/reconcile_open_lots.py` — тупо перечитать все сделки с биржи: стирание fills+lot'ов символа → реимпорт через штатный `_import_normalized_fills` (чанки7д, rate-limit-safe, guard: пустые fills → не трогать), сверка лотов с позицией биржи после. Прогон: SP500/AMD = бирже точно; прочие FLAT. «Rebuild all analytics» на странице — только пересчёт производной из ЛОКАЛЬНЫХ fills (не ходит на биржу) — реконсиляция закрывает именно этот пробел.
## 2026.12.16-044
- **Лампочки экономических событий (календарь) + редизайн шапки брокеров + живой статус сессии MOEX:** (1) В первой колонке под Save у6 тикеров (NATURALGAS/SP500/XAUT/GC1!/FF1!/AMD) — лампочка-SVG:5 цветов по ближайшему событию (серый>5д → жёлтый≤5д → оранж≤48ч → красный≤24ч → ярочно-красный≤6ч) + цифра дней; tooltip и клик → модалка событий (когда MSK | событие | **описание по-русски** | impact | forecast | previous). Источники: ForexFactory week JSON (USD High/Medium + всегда Natural Gas Storage для газа) + Nasdaq earnings (AMD,8 дней), hourly daemon (`app/calendar_events.py`), кэш `config/events_cache.json`, сбой источника не затирает старые данные. (2) Шапка брокеров: название+контролы по краям, портфель/остаток/ГО — три равные колонки по ширине ячейки. (3) Карточки брокера manual-строки:2 строки вместо6 (время·часы·CLOSED / markets·target·mode). (4) Статус сессии finam/alor — live из Finam Schedule API (`/api/broker-session`, кэш1ч): часы07:00-23:50, выходные Special-сессии видны когда попадают в горизонт; локальный JS-расчёт не перетирает. (5) Опции: инфо по символу без дублей, стакан bid-first, своя цена в рамке, без «ПОКУПКА», qty-поле в стиле фьючерсов, TG-уведомления одной строкой (`ТЕО SF645BO712.29 ->12.28`, без @биржа/без bid-ask), мини-журналы максимум10 строк.
## 2026.12.16-043
- **Опционы: живая строка в админке (Finam Trade API WebSocket, push без опроса):** строка «ОПЦИОНЫ» в таблице после описания, перед фьючерсами. В ячейке Finam: символ, qty-поле в стиле фьючерсных ячеек (исполнено/всего, цвет по состоянию), тео+IV обычного кегля, мини-стакан3 строки (bid первым, цена своей заявки обведена рамкой — сторона видна по рамке, без слова «ПОКУПКА»). Статусы заявок и WS — в минижурнале, максимум10 строк (как и в фьючерсах — fix для AMD multi-path). Клиент: `app/finam_options.py`, подписки `ORDERS`+`QUOTES`+`ORDER_BOOK` через `wss://api.finam.ru` (secret → access key, файл `broker/finam/tradeapi.secret` gitignored), reconnect с backoff, опционы определяются через GetAsset (`type=OPTIONS`). API: `GET /api/admin/options` (доступ по finam-праву), свой interval авторефреша строки. TG одной строкой: `ТЕО SF645BO7 12.29 -> 12.28` на каждое изменение тео (без @биржа, без bid/ask) и `✅ Исполнен SF645BO7 BUY 1/1 @ 10.67` при филле — qty в ячейке заполняется автоматически.

## 2026.12.13-042
- **CRITICAL fix: RF smart-inc window — текущая цена vs последний филл (не средняя):** Finam **не отдаёт avg** в позиции (`average_price` пустой) → гейт получал `avg=None` и **fail-open** пропустил ADD в 08:00 (alor skip, finam filled −2→−4). Теперь: **mark = текущая цена** (Finam `current_price.value`, Alor orderbook), **anchor = цена последнего филла** (analytics `last_fill_price`, fallback сделки биржи); `|mark−anchor| ≤ w_tal×tStep` → skip. **Fail-closed**: ADD без mark/anchor → skip, никогда не слепой fill. `rf_price_outside_window` unit-tested на кейсе 08:00 (425.97 vs 424.22, wind10 → skip). Урок: API каждой биржи проверять отдельно. 198 tests OK. Live: finam mark=425.97 → SKIP, alor → SKIP.

## 2026.12.13-041
- **Мини-журнал: qty у RF-ног (alor/finam):** `_journal_order_qty` читает `request.quantity` (workspace executor) и cell `qty` — раньше RF-записи писались с `qty=null` и `requestSize=contracts` без числа. Read-fallback также парсит `"quantity":N` из details — старые строки сразу показывают `1c`/`2c`. `_qty_with_unit` не пишет голый unit. Пример: `10:00:10 2s·as_05 1c alor:ok` / `15u bingx:skip` / `2c finam:ok`. 194 tests OK.

## 2026.12.13-040
- **smart-inc для alor/finam (крыжик + tStep + w_tal), только gate без подтягивания:** в ячейках RF появился checkbox smart-inc и редактируемые **tStep** / **w_tal**. Правило: при включённом smart-inc **add** выполняется только если `|avg−mark| > w_tal×tStep`, иначе skip `avg_within_window`. **Без** подтягивания до tal, **без** масштабирования qty — qty всегда из ячейки. Hook `w_tal` перекрывает ячейку; flat / close-opposite не гейтятся; без tStep или w — gate off. UI/persist: `server.py` (alor/finam строка smart-inc), gate: `execution._rf_smart_inc_window_gate` + `rf_smart_inc_window`, позиция/avg: `SmartOrderExecutor.get_position_avg_and_mark` (Alor `avgPrice`, mark из стакана). 194 tests OK.

## 2026.12.13-039
- **Мини-журнал: цвет только по каждой ноге, без фона ряда:** убран aggregate-тинт `<tr>` («red если fail хоть у одной»). Каждая строка пути красится только своим статусом: `alor:fail` → red, `bingx:skip` → yellow, `finam:ok` → green.

## 2026.12.13-038
- **Мини-журнал: по строке на путь мульти-route (без «средней температуры»):** сигнал с N назначениями даёт N строк, каждая со своим qty и `broker:status` — `09:00:13 2s 1c alor:fail` / `09:00:13 2s 15u bingx:skip` / `09:00:13 2s 2c finam:fail`. Никаких склеенных статусов и общего qty. Fallback qty из `details.requestSize`, если в записи qty пуст (RF-ноги). Лимит = 5 сигналов до expand, рендер до 15 строк; тинт строки — fail если есть fail хоть в одной ноге, иначе skip.

## 2026.12.13-037
- **Мини-журнал: статус по каждому пути мульти-route (AMD alor/bingx/finam):** раньше при ошибке одной ноги писался общий `fail` (или строка не появлялась вовсе — split-джобы пишут только `webhook-destination`, а минижурнал читал только summary `webhook`). Теперь записи одного сигнала (ticker+time) группируются: одна строка вида `06:00:13 2s·as_05 15u alor:fail bingx:skip finam:fail`. Одиночный путь — прежний bare-статус (`ok`/`skip`/`fail`). Подсветка строки: fail если есть хотя бы один fail, иначе skip.

## 2026.11.21-036
- **Мини-журнал: тип сигнала (acond) и округление USDT:** в запись журнала (summary + multi-dest) добавлено поле `acond` из пейлоада TV; op в мини-журнале теперь вида `2l·as_05` (без acond — как раньше, для старых записей). Количество в USDT округляется до2 знаков: `36432.878091999955u` → `36432.88u` (contracts не трогаем — у них своя точность).

## 2026.11.21-035
- **Fix: `KeyError: 'qty'` на RF-назначениях (alor/finam/schwab) — execution_error каждый час по AMD:** ловушка eager-default в Python — `destination.get('qty', payload['qty'])` вычисляет `payload['qty']` ДО вызова get, поэтому при пейлоаде TV **без поля qty** (шаблон AMDUSUSDT.P: `acond/as_05` — там только tal/w_tal) падало даже при наличии qty в ячейке. Так падали все RF-ноги маршрута AMD (AMDF, AMDF@RTSX) с16:00 и17:0012.12 (bingx-нога при этом корректно скипалась). Исправлено во всех8 местах: `payload['qty']`/`payload['side']` → `.get()` (workspace-executor, finam-legacy, schwab, side-поля bybit/bingx/finam).

## 2026.11.21-034
- **Ускорение flip-исполнения BingX ≈5с → ≈2с (замеренный разбор 11.12 13:00):**
  - **A.** Один `get_positions` на джобу — avg_tol-пробник, limit-cap-пробник и `get_positions_before` делят общий pre-close снапшот (было 3 GET ≈0.75с → 1).
  - **B.** Убран foreground `sync_exchange_fills` из smart-inc (Bybit+BingX, ≈0.85с) — счётчик баров считает только WHR-филлы (030), свежесть даёт **новый фоновый fills-sync** (per-broker, 60с, инкрементально с последнего филла + 5мин overlap, bootstrap 48ч) для всех routing-символов.
  - **C.** `get_position_mode` + `get_balance` стартуют на daemon-потоке ДО `prepare_limit_order` (~1с стакана) и перекрываются им.
  - **stageTimes**: каждый `_set_stage` пишет `[name, epoch_ms]` в request; в журнале строка `stageTimes=+0ms:recv>+123ms:init>…` (от получения вебхука) — тайминг каждого этапа виден посекундно без реконструкции.

## 2026.11.21-033
- **Flip «закрытие OK + open скипнут» → две записи в журнале:** когда close прошёл, а open/add заблокирован ячейкой `limit` (или smart-inc), раньше одна запись `placed` с qty открытой позиции маскировала скип (это был спорный кейс газа 11.12 13:00:22: закрыт лонг 114.319 contracts, add 131409.119 USDT пропал по limit=2000 без видимой записи). Теперь: главная запись показывает **qty закрытия** (contracts), вторая запись — `status=skipped` с текстом причины и `orderNotional` (попадает и в мини-журнал админки: kind=webhook). Причина также сохраняется в `request.openSkipReason` (Bybit+BingX).

## 2026.11.21-032
- **risk-sync skip'ы пола/лимита → статус `warning` (жёлтая строка):** `already_at_floor` и `max_margin_reduction` больше не пишутся в журнал как `error` — это состояние «биржа не разрешает снимать маржу», а не сбой исполнения (AMD 11.12: `maxMarginReduction=0`, пока позиция в большой прибыли — биржа считает прибыль занятой маржой и запрещает reduce; спамило error каждые 5с). В журнале появился статус `warning` + жёлтая подсветка строки + пункт в фильтре статусов.

## 2026.11.21-031
- **risk-sync reduce clamp к `maxMarginReduction`:** periodic `_bingx_risk_sync_once` больше не запрашивает у биржи снятие маржи сверх лимита позиции — раньше целевое снятие (например 3.45 USDT у AMD) превышало `maxMarginReduction` биржи и каждые 5с сыпалась ошибка `101253 Adjustable margin is insufficient` (676 записей в журнале). Теперь `reduce_amt = min(расчёт, maxMarginReduction)`; лимит 0 → skip `max_margin_reduction`.

## 2026.11.21-030
- **Счётчик smart-inc считает только сделки WHR:** ручные сделки из UI биржи (импорт `exchange-sync:*`) больше **не сбивают ритм** — не сбрасывают бар-счётчик и не триггерят same-bar skip. `bars_since_last_fill`/`hours_since_last_fill` игнорируют exchange-sync филлы; считаются только WHR-сигналы (сигнальные филлы). Новая позиция на flip по-прежнему `qty ячейки × bars с последней WHR-сделки` (с restart-окном и капом). 182 tests OK.

## 2026.11.21-029
- **Hotfix: NameError `job` ломал все хуки** (с `027`) — `summary_needed` в `_record_webhook_decision` читал `job.subCount`, а `job` там не в области (функция получает `decision`). Теперь: `destIndexBase`/`subCount` пробрасываются из job в decision в `_process_webhook_job` — заодно это чинит **plumbing execution_id для split-джobs** (раньше destIndexBase не доходил до аналитики). Ошибка проявилась на газ-хуках `jobId=1a5fd24f…` (`name 'job' is not defined`). 181 tests OK.

## 2026.11.21-028
- **Настройки итогового PnL для keep/close на flip (Bybit+BingX)** — новая секция Settings «Close / flip PnL», 4 чекбокса (живьём, без рестарта): `FLIP_CLOSE_ONLY_PROFITABLE` (вкл — закрывать только прибыльные по итоговому PnL; выкл → всегда), `FLIP_CLOSE_COUNT_FEES` (вкл — entry+exit комиссии), `FLIP_CLOSE_COUNT_FUNDING_PROFIT` (**выкл** — прибыль по фандингу «экстра», в PnL не входит), `FLIP_CLOSE_COUNT_FUNDING_LOSS` (вкл — убыток фандинга → keep). Дефолты = «закрываем прибыльную сделку со всеми комиссиями и убытком фандинга». Гейт: `finalPnl = price_pnl − [комиссии] ± [фандинг по флагам]`; accrued = upnl − price_pnl (уже в unrealisedPnl), settled — из локального стора. Журнал keep/close: `finalPnl/pricePnl/fundingTotal/settledFunding`.
- **Фоновый синк фандинга без запросов при закрытии:** per-broker потоки `funding-sync-bingx/bybit` (60с) синкают `FUNDING_FEE`-записи (BingX income / Bybit transaction-log) только по символам с открытой позицией → `exchange_income`; путь закрытия читает **только локально** (fallback-fetch только при cold start). Расчёты: gas 4ч, SP500/AMD 8ч — 60с-опрос подхватывает через 15–60с после расчёта. 180 tests OK.

## 2026.11.21-027
- **Per-broker независимость (4 пункта ревизии):** (1) **вебхук-очереди**: своя FIFO-очередь + **ровно 1 воркер на брокер** (порядок внутри биржи сохраняется, биржи идут параллельно; воркеры лениво при первой задаче); multi-destination маршрут **разбивается на job по брокерам** (общий jobId = один сигнал TV, `destIndexBase` — уникальные execution_id, summary как раньше у multi-dest). `WEBHOOK_QUEUE`/`WEBHOOK_WORKER_COUNT` удалены. (2) **метрики**: 5 независимых потоков (alor/bybit/bingx/finam/schwab), висящий брокер задерживает только себя; убран on-demand combined refresh. (3) **trade-sync**: отдельные потоки finam и alor. (4) **локи**: journal-append, webhooks.jsonl, fee_rates.json (раньше писались параллельно без защиты). 170 tests OK.

## 2026.11.21-026
- **Risk-sync частота: убран пол 10с, два независимых цикла.** Старый `time.sleep(max(10, …))` игнорировал `…INTERVAL_SECONDS=5` → эффективная проверка ~11–12с; в флеш-краш SP500 (21:40 UTC, −103 пункта за минуту, ликвидация :26) последний check был :16, следующий — после ликвидации. Теперь: **отдельные циклы BingX/Bybit** со своим интервалом, `cycle+sleep ≈ interval` (floor 1с) — при вашем 5с реальный период ≈5с; Settings help «Мин 1». Цикл и так делает один `get_positions` на все позиции. riskPct ячейки SP500 уже =7 (вручную; буфер ≈144 пункта) — не менялся. 166 tests OK.

## 2026.11.21-025
- **Flip keep/close гейт = netPnl ≥ 0 (все комиссии):** close только если `netPnl = upnl − entry − exit ≥ 0` — «не закрывать в минус», entry-комиссии считаются (правило пользователя; `decisionPnl` — только journal). Неизвестный upnl → close (без изменений). Диагноз ночного SP500: −2.6478 в 00:40 MSK — **ручное/внешнее закрытие** (`exchange-sync` fill sell 0.0247 @7164.5, в журнале WHR ордера нет); собственное закрытие WHR в 03:22 MSK — остаток 0.0041 **в плюс** (+0.024). Тесты smart-inc pin'ят env SMART_INC (независимо от правок `.env`). 163 tests OK.

## 2026.11.21-024
- **Admin: статус-подложка строки + постоянный мини-журнал под тикером:** (1) строка админки окрашивается по последней операции из журнала — **skip → жёлтая**, **fail → красная** (как journal-row-*; зебра перебивается, ok — без подложки). (2) В ticker-ячейке (в свободной высоте от BingX/ByBit-колонок, размер строки не растёт) — **5 строк** мини-журнала: `HH:MM:SS op qty result`, op = `2l/2s/b/s/close`, result окрашен: ok — зелёный, fail — красный, skip — жёлтый. Источник: текущая неделя журнала (kind webhook/quick-order, без `accepted`-ack), кэш 5с; `/api/admin/cells` → `ops` + авто-refresh патчит строки. Help: pos красный = шорт (значение < 0), не статус. 162 tests OK.

## 2026.11.21-023
- **Build footer shows real changes:** footer was `build <ver> / server.py <hash-of-server.py-only>` — releases touching only `execution.py` left the hash stuck, so the version looked «unchanged». Now: **`build <ver> / app <hash-of-all-app-*.py> / <deploy time local>`** — any code change moves the hash. Auto-refresh also patches `#build-footer` in place (long-lived pages show fresh deploys without reload). `/api/admin/cells` carries `build.text`. 160 tests OK.

## 2026.11.21-022
- **Existing position + tal/w_tal «не добавлять» → skip add (hours только для новых):** SP500-инцидент (short 0.0548@7256.2, mark 7257.4, tStep 1.5, tal 2, w_tal 3): gap 1.2 < wind 4.5 → `windGate=within_window`, но код падал на hours (bars 11 × qty 10 → 100) и шёл в false-limit. Теперь `within_window` и `avg_in_range` у существующей позиции → **чистый skip add** (`avg_within_window` / `avg_already_in_range`); hours-путь размеряет только **новые** позиции. Close/keep по C-A работают. Плюс: `_run`-skip теперь пробрасывает `skipped`/`skipReason` через обёртку ответа — журнал корректно статусит `skipped` (жёлтый фон) вместо `placed`. 158 tests OK.

## 2026.11.21-021
- **Fix limit gate units (false `limit_reached`) + yellow skip in journal:** the limit compared hours-scaled qty as **contracts** (`qty × price`) while the wire order is **`openQtyKind=usdt`** (`quoteOrderQty`) — SP500 cell (`qtyKind:contracts`, qty=10, limit=2000) sized 100 → gate saw 100×7250=725k ≫ 2000 → skip, but the real order would have been **100 USDT**. Now the gate + journal `sizingBasis` use the **wire unit**: BingX `open_qty_kind` (always usdt), Bybit avg_tol → contracts (mirrors `order_qty_kind`). Journal: **skipped rows get a soft yellow background** (`.journal-row-skipped`). 155 tests OK.

## 2026.11.21-020
- **Fix tal/w_tal cell persist (C-impl regression):** background persist wrote `tal`/`w_tal` into a **detached** `deepcopy(route)` and then saved a **different** config clone — the update never landed in routing.json (cells showed empty since 2026-12-01; gas values were stale). Now `_persist_cell_w_tal` finds the route **by id inside the config clone it saves**. Note: execution always used the **hook** values (`tal_eff = hook.tal × tStep`) — only the informational cell display was broken; hooks without `tal`/`w_tal` are still rejected `400 missing_fields`. 152 tests OK.

## 2026.11.21-019
- **Audit wave 3 (hot-path performance):** (1) **`reload_env()` mtime-cache** — .env re-read only when the file changed (was parsed on every GET/POST incl. webhooks). (2) **observed_signals compact dump** (was pretty indent=2 rewrite per signal). (3) **journal rotate/prune rate-limited to 1/hour** (was glob+gzip on every append). (4) **BingX `get_contract` TTL cache 1h** per (testnet, symbol) — was 2-4 RTT on every order. (5) **fills twin lookup sargable** — `abs(qty)/abs(price)` in WHERE replaced with range predicates + `idx_fills_logical(broker,symbol,side,qty)` + `idx_fills_broker_order_id` (sync-import dedup was a scan per row). (6) shared `_fill_time_epochs` for hours/bars_since_last_fill; measured: `ORDER BY datetime()` early-stop is 4x SLOWER at ~1k fills than the plain scan (parse-bound ~5.6ms/1k rows) — plain scan kept. 149 tests OK.

## 2026.11.21-018
- **Audit wave 2 (MED correctness + disk/FD):** (1) **exchange-sync twin link** — journal fill matching an already-imported exchange-sync fill (same broker order id + side/qty/price) **links** the twin to the WHR signal instead of inserting a duplicate row (`_find_twin_fill_id`); restores signal-time bars + no duplicate fills. (2) **`%` values rejected** in `_parse_positive_float` (tStep/tal/w_tal are absolute price steps; `'0.5%'` no longer silently becomes 0.5). (3) **webhooks.jsonl rotation** — size cap 10MB × 5 files (~50MB), was unbounded. (4) **SQLite connections closed** — `_db()` contextmanager (commit/rollback **+ close**), was refcount-GC churn under ThreadingHTTPServer. (5) **bg thread single-flight** — `_spawn_sync_fills_bg` per (broker,symbol) skip-if-running; `_spawn_persist_w_tal` coalescing worker (latest values, one thread). (6) journal `queue_backlog` warning at depth ≥ 20 (rate-limited 60s). Doc: cell `limit` = max one open/add order notional. 145 tests OK.

## 2026.11.21-017
- **Audit wave 1 (correctness, live-trading risk):** (1) **same-bar / avg_in_range / need_below_min no longer block the flip close** — like `limit` C-A, close/keep of an opposite leg always runs; only the open/add is suppressed (`openSkippedBySmartInc`). (2) **limit probe failure no longer cancels close** — probe exception or one-way `BUY/SELL` side mismatch → `open_limit_skip` fail-open, `_run` decides; BingX probe normalizes `BUY→LONG`/`SELL→SHORT`. (3) **Bybit avg_tol qty units** — avg_tol `need` is contracts and is now placed as `contracts` (was sent as `usdt` → order undersized ~price×). (4) **unknown upnl → close, not keep** — `flip_close_net_pnl` returns `decisionPnl=None` (fails toward close) instead of coercing to 0 → −exitFee → keep; `_bingx_position_upnl` unknown → `None`. Journal keeps `openSkippedByLimit` on limit-early-return too. 142 tests OK.

## 2026.11.21-016
- **Webhook timeout fix (C):** split catalogs out of routing.json → `config/symbol_limits.json` + `config/lookup_symbols.json` (routing 13MB→14KB). mtime config cache; persist w_tal in background after 202; save catalogs only on lookup sync (`write_catalogs=True`). Webhook answer ~2ms, persist ~9ms (was load 3.2s + save 3.8s > TV timeout). Backup/restore includes sidecars.

## 2026.11.21-015
- **Flip keep/close C:** (A) cell `limit` no longer cancels close — if opposite exists, close/keep still runs; only open/add is skipped (`openSkippedByLimit`). (B) keep vs close uses **decisionPnl = upnl − exit fee** (entry fees sunk, journal-only in `netPnl`). Profitable upnl no longer kept just because historical entry fees exceed it.

## 2026.11.21-014
- **Same-bar = absolute TF bars of signal time (not fill time):** `bars_since_last_fill` uses `signals.received_at` for WHR fills + current `_receivedAt` (queued with job). Delayed execution that lands a fill inside the next wall-clock bar no longer falsely skips the new-bar signal. exchange-sync fills still use `observed_at`. Absolute `epoch // (tf*60)` buckets.

## 2026.11.21-013
- **Cell `limit` semantics fix:** max notional of a **single** open/add order. Calculated order **> limit → skip** (`limit_reached`), no partial cap. Order ≤ limit → pass. Close never limited.

## 2026.11.21-012
- **Cell `limit` (USDT notional) for open/add only:** cap order so current position notional + order ≤ limit; already at/over limit → skip `limit_reached`. Close/reduce never capped. Risk/margin checks still run on the capped size. UI `lim` on risk line. BingX + Bybit. Journal `openLimit`.

## 2026.11.21-011
- **Taker fee store:** refresh on **server start** (background, journal `fee_rates_refresh`) + reuse for **24h**; persisted `data/fee_rates.json`. No RTT per flip. Fallback Settings only if exchange API fails and no last value.

## 2026.11.21-010
- **Flip close fee = live exchange taker rate:** BingX `commissionRate.takerCommissionRate`, Bybit `GET /v5/account/fee-rate` → `takerFeeRate` (decimal → %). Cached **60s**. Close is taker (join book). Fallback Settings `BINGX_/BYBIT_FLIP_FEE_RATE_PCT` only if API fails. Journal `feeSource=exchange|settings`. New Bybit `get_fee_rate()`.

## 2026.11.21-009
- **Flip keep/close uses net PnL (fees included):** `net = unrealised − entry fees (open_lots) − exit fee est (notional × FLIP_FEE_RATE_PCT)`. Keep only when **net < 0** (gross profit that is net-of-fees loss stays open under hedge). Journal `keepOpposite`/`closeOpposite`: `entryFees`, `exitFeeEst`, `netPnl`, `notional`; reason `cross_net_loss`. Live settings `BINGX_FLIP_FEE_RATE_PCT` / `BYBIT_FLIP_FEE_RATE_PCT` (default **0.05**%). Bybit + BingX.

## 2026.11.21-008
- **tStep base + dual hook multipliers (scheme A):** cell **`tStep`** = absolute base (legacy `smartIncTol` fallback). Webhook **`tal`** and **`w_tal`** are multipliers: `tal_eff = tal × tStep`, `wind = w_tal × tStep` (each from base). Both hook fields **required** (`tal`+`w_tal`). Cell **tal** / **w_tal** are **informational/readonly** (last hook values; `Wind_tal` kept as alias). UI: `risk … tStep` / `smart-inc ×[TF] tal w` narrow. Gate and avg_tol use effective values; journal `tStep`/`talMult`/`windMult`.

## 2026.11.21-007
- **Admin soft auto-refresh (no page blink):** replace full `location.reload()` with `GET /api/admin/cells` + in-place input patches (Wind_tal always; symbol/qty/risk/tol/tf/flags only when row is clean and field not focused). Same interval setting `WEBHOOK_ROUTER_UI_AUTOREFRESH_SECONDS`.

## 2026.11.21-006
- **Admin auto-refresh setting:** `WEBHOOK_ROUTER_UI_AUTOREFRESH_SECONDS` (Settings → admin, default **5**, 0=off). Admin page reloads on that interval; **skips** while a row is dirty, an input is focused, or the book modal is open. Header shows `Авто-refresh: Nс`.

## 2026.11.21-005
- **Dynamic w_tal window:** webhook field **`w_tal`** (replaces legacy `qty`) is a **multiplier** for cell `tal`: effective window `wind_tal = w_tal × tal`. Gate: `gap ≤ wind_tal` → no avg_tol; else pull to tal. Cell field **w_tal** is **informational/readonly** — last multiplier from the hook (`_persist_cell_w_tal`). Missing `w_tal` in payload → 400 `missing_fields`. Qty falls back to cell when payload has no `qty`.

## 2026.11.21-004
- **Routing cell layout:** `tal` on the **risk** line, `w_tal` on the **smart-inc ×бары** line (two compact rows, not four). Checkbox rows `padding-left:8px` so smart-inc/hedge are not flush to the cell edge. Flex inputs override `.quick-qty` so pairs fit 180px.

## 2026.11.21-003
- **Routing cell UI:** smart-inc lines stacked — `smart-inc ×бары [TF]` / `tal [ ]` / `w_tal [ ]` (was one overflowing row). Label `Wind_tal` → **w_tal** (form key stays `Wind_tal`).

## 2026.11.21-002
- **Wind_tal window for avg_tol** (BingX + Bybit): new per-cell field `Wind_tal` (absolute points). avg_tol catch-up runs only when `|avg−mark| > Wind_tal`; inside the window no pull-to-tal (micro-flicker does not inflate the position). `smartIncTol` stays the pull target (tal). Base bars/hours add unchanged. Empty Wind_tal = gate off. Journal `smartInc.windGate=within_window` + `windTal`/`windGap`. UI: `tal` + `Wind_tal` inputs on smart-inc line.

## 2026.11.21-001
- **TG alert header format:** `bingx:NATURALGASNGUSDT.P 2short qty=17.0044usdt src=TV` (broker prefix, real qty+unit glued, space-separated src). Then status + bare error.

## 2026.11.20-001
- **Telegram error alerts:** compact format — `TICKER side qty=<real wire size> src=TV` / `Execution error (status)` / bare error (no `brokers:` / `broker:symbol` on single dest). Qty from `destination.request` (post smart-inc), not TV flag `qty=1`.
- **Journal summary qty:** webhook/quick summary rows use executed `request.qty` (`_journal_order_qty` on exec dest), not route-config payload qty.

## 2026.11.19-008
- **BingX: drop post-flip `set_margin_type` re-ensure** — positions stay isolated; only remaining call is on brand-new open. One less RTT on every flip.

## 2026.11.19-007
- **BingX fewer `set_margin_type` calls:** only on brand-new open (no target leg, not flip/keep). Adds and keep-loser skip the extra POST (BingX rejects it while positions are open anyway); flip still re-ensures ISOLATED after close. Journal `marginTypeEnsureSkipped=add_existing|flip_or_keep_path`. Cuts one RTT from add/keep latency.

## 2026.11.19-006
- **Risk-sync window is a live per-broker Settings:** `BINGX_RISK_SYNC_WINDOW_PCT` / `BYBIT_RISK_SYNC_WINDOW_PCT` (default **30**). add when `risk ≥ target×(1+window/100)`, reduce when `risk ≤ target×(1−window/100)` — applies without restart. Journal shows `win±N%`. Hardcoded 30% constants remain only as defaults/tests.

## 2026.11.19-005
- **Timeout journal B:** on `timeout after 25s`, report live `stage`/`stageTrace`/`nettingAction`/`smartInc` from in-flight `request_payload` (`_LIVE_REQUEST`) instead of empty `destination.request` (`stage=null`).

## 2026.11.19-004
- **BingX pre-trade faster (A+C):** (C) parallel `get_balance ∥ get_positions` when no dual-mode snapshot; (A) reuse `before_snapshot` / post-close cache instead of duplicate GETs in `_ensure_pretrade_margin` (`preTradePositionsSource`, `preTradeBalanceSource`). Cuts ~2 RTT from webhook→place.

## 2026.11.19-003
- **BingX flip re-ensure ISOLATED after close:** when opposite is closed and symbol is flat, call `set_margin_type(ISOLATED)` before opening target (`set_margin_type_before_target_open`). Fail → journal `marginTypeEnsureBeforeTargetOpenFailed`, **order continues** (does not abort). Enables isolated mode on the new leg after a hedge flip while the old position still blocked the switch.

## 2026.11.19-002
- **Settings split BingX vs Bybit** (no more shared `alsoIn` fields): per-broker keys `BINGX_SMART_INC_*`, `BINGX_RISK_SYNC_*`, `BYBIT_SMART_INC_*`, `BYBIT_RISK_SYNC_*`. Readers use `env_*_per_broker` with fallback to legacy `SMART_INC_*` / `RISK_SYNC_*` (migration). `.env` seeded with both prefixes from current values. Each section edits only its own keys.

## 2026.11.19-001
- **Pre-trade margin uses exchange leverage** (BingX + Bybit): gate = `expected_notional / leverage` when position leverage known (e.g. 99x → ~1.01% notional), fallback risk% formula only if leverage unknown. Prevents risk formula (1.5% at 20%) from blocking adds that fit available×lev. Journal `preTradeTargetSource=leverage:N|risk_formula`.

## 2026.11.18-004
- **BingX keep-loser pre-trade margin fix:** `_ensure_pretrade_margin` no longer reads isolated margin from the **opposite** leg when `_bingx_extract_position` falls back (SHORT open, opening LONG). Side mismatch → `current_iso=0` → new-position path (balance check only), not `adjust_isolated_margin(LONG)` → no more `109400 position not exist`. Journal `preTradePositionSideMismatch`.

## 2026.11.18-003
- **Risk-sync bidirectional (±30% window):** add when `risk ≥ target×1.3` (as before); **reduce** when `risk ≤ target×0.7` (frees locked margin → available for adds). Applies to periodic BingX/Bybit risk-sync **and** post-trade adjust. Floor: `notional/leverage` (never below exchange min). Bybit `remove-margin` adapter; BingX `direction_type=2`. Journal `action=add|reduce`. Settings help updated.

## 2026.11.18-002
- **Hedge ≠ cross margin:** cell `hedge` (key `cross`) now only enables **dual-side keep-loser** on flip. Removed force `set_margin_type(CROSS)` / Bybit `trade_mode=0`. Margin stays **ISOLATED** so BingX risk UI and WHR riskPct/risk-sync work normally. Pre-trade add_margin fail → abort again (isolated semantics). routing.json cells: `marginType` CROSS → ISOLATED.

## 2026.11.18-001
- Routing UI SAVE: dirty-signature and POST FormData now include `select[name]` (was `input` only) — changing **smartIncTf** enables Save and persists the value. Broker-cell disable also covers `select`.

## 2026.11.17-001
- **smart-inc TF (per-cell):** new cell select `smartIncTf` = `1м 5м 8м 10м 15м 20м 60м 280м День` (default **60** = prior hour-like behavior). Multiplier = **completed bars of that TF** since last fill (not clock-hours); same-bar skip (`smart_inc_same_bar`); restart threshold `SMART_INC_RESTART_HOURS` now means **bars of cell TF** (legacy env key); cap `SMART_INC_MAX_MULTIPLIER` unchanged. Journal `smartInc.mode=bars` + `tf` + `barsSinceLastFill`.

## 2026.11.10-001
- Rename routing checkbox label **CROSS → HEDGE** (field key stays `cross` for config compat). Semantics: **one checkbox** = on flip keep the **losing** opposite leg and open the reverse in parallel (dual/hedge); off → always close→open. Profit/flat opposite still closes when on.
- **Margin type never aborts the order** (Bybit `set-margin-mode`, BingX `set_margin_type` / before-target-open): reject → journal `crossMarginEnsureFailed` + message, order continues. Dual-side enable failure still fails closed (`dual_side_enable_failed`) — required for keep path.

## 2026.11.09-003
- BingX cross + open position: `set_margin_type` reject *«close open positions / cancel pending orders»* → **soft-continue** (journal `crossMarginEnsureSkipped=open_position`); add to existing leg is **not** cancelled. Flip path re-ensures CROSS **after close when flat** (`set_margin_type_before_target_open`, hard fail if rejected) so the opposite open gets cross mode.

## 2026.11.09-002
- BingX `set_margin_type`: wire map `CROSS` → `CROSSED` (API enum is `ISOLATED|CROSSED|SEPARATE_ISOLATED`). Journal/UI keep `CROSS`. Fixes `cross_margin_set_failed` on first gas cross order (14:06).

## 2026.11.09-001
- BingX per-cell `cross` checkbox (same as Bybit): `set_margin_type(CROSS)` before open/add (fail → `cross_margin_set_failed`, no order); on target-direction flip with **losing** opposite — keep both legs (`nettingAction=target_direction_keep_opposite_then_open_target`, `keepOpposite.reason=cross_loss`) + dual-side; profit/flat → normal close→open; final reconcile allows both legs when keeping.
- **Margin top-up always runs per cell `riskPct` on both Bybit and BingX** (pre-trade, post-trade, periodic risk-sync) for isolated **and** cross — never skip top-up to avoid liquidation. Cross: API reject of `add_margin` / no-effect verify → journaled (`preTradeAddMarginFailed` / `preTradeAddMarginNoEffect`), order still placed (Bybit parity); isolated keeps hard abort on pre-trade reject.
- Journal BingX `cross` + `marginType=CROSS|ISOLATED`. Risk-sync does **not** skip cross cells.

## 2026.10.22-001
- Bybit per-cell `cross` checkbox (routing UI, Bybit only): on flip, if opposite leg is in **loss** (`unrealisedPnl < 0`) — do **not** close it; enable dual-side (auto) + cross margin (`tradeMode=0`) and open the other direction so both legs stand (loss not realized). Profit/flat → normal close→open.
- Journal `nettingAction=target_direction_keep_opposite_then_open_target` + `keepOpposite` (side/qty/upnl); analytics books it as add, not reduce.
- Cross cell skips isolated risk top-up (`set trade_mode=1`, `add_margin` pre/post); `set_margin_mode` now sends `category=linear`; new `set_position_mode` for dual-side. Dual/cross API failure → `dual_side_enable_failed` / `cross_margin_set_failed`, no second order.
- Settings: `SMART_INC_RESTART_HOURS` (default 36) — idle gap that resets smart-inc multiplier to ×1 (separate from `SMART_INC_MAX_MULTIPLIER`).
- smart-inc same-hour: skip only when avg already in tol; outside tol → avg_tol catch-up even in the same hour. Journal `qty`/`qtyUnit` now come from the real order request (e.g. 200 usdt / 0.002 contracts), not TV payload qty=1.
- WHR journal `route_not_found` returns HTTP 202 (TV no longer shows 404 delivery errors); Finam orderbook parses v1 `orderbook.rows`; status `filled` when a fill is confirmed.

## 2026.10.11-001
- Periodic BingX risk sync: every RISK_SYNC_INTERVAL_SECONDS (default 90s) check terminal riskRate of all open BingX positions; when risk grew ≥30% over the target, add isolated margin so risk returns to target (cell `riskPct` from routing, else `RISK_SYNC_DEFAULT_PCT`).
- Margin is only ever added in this loop, never reduced; adjustments are journaled as `kind=risk-sync` (filterable on the Journal page); `dryRun` BingX config skips the loop.
- New Settings → BingX fields: `RISK_SYNC_ENABLED` (checkbox, default on), `RISK_SYNC_INTERVAL_SECONDS` (default 90, min 10, applied without restart), `RISK_SYNC_DEFAULT_PCT` (default 12, 0 = only positions with a cell riskPct).
- Settings page: `bool` fields now render as a real checkbox (unchecked saves `false`); settings-save journal records old → new values (secrets masked as `***`).

## 2026.10.06-001
- Smart-inc mode (BingX only): per-cell checkbox `smartInc` scales order size = cell qty × hours since last fill for that ticker on that exchange.
- Hours are counted as whole clock-hour buckets: same clock hour after a fill → multiplier 0 → order is skipped entirely (variant 3, no close/open).
- No fill history or gap ≥ 36h → multiplier 1 (fresh start); multiplier capped by SMART_INC_MAX_MULTIPLIER (Settings → BingX, default 36).
- Applies to target-direction signals (2long/2short) only; reversal close stays full-size, same-direction adds are scaled too; pre-trade risk/margin checks use the scaled size.
- Fill age source: `fills(broker,symbol,observed_at)` in trading_analytics.sqlite3; `request.smartInc` block logged for audit.
- New settings field type `int` + per-field help text on the Settings page.

## 2026.10.05-001
- Broker symbol lookup order: symbols already in routing first, then instruments.json catalog, then full exchange list (type-to-filter).
- Telegram alerts on execution errors (notify was unreachable after main(); now called from job path).
- BingX hedge positionSide: LONG/SHORT lots do not net against each other; dedupe logical twin fills.
- BingX round-trips: net/gross/fee from REALIZED_PNL + TRADING_FEE; gas close 05-10 = +0.263104 USDT.
- Unify fee sign (always <= 0); net = gross + fee on all brokers; daily_trade_stats rebuilt from round-trips after overlay.
- Income table: FUNDING / DEPOSIT / WITHDRAW as separate lines (funding included in stats).

## 2026.10.02-001
- Full Alor/Finam account trade sync + cash-unit performance stats (RUB/USDT split, years/YTD, broker+year filters).
- BingX risk: target terminal `riskRate` (Risk field) = riskPct%; check adjust_isolated_margin responses with min-margin fallback.
- Do not override BingX leverage (user sets it in terminal).
- Pre-trade add_margin to riskPct target before placing order; abort without placing if free margin is short.
- Post-trade risk verify/adjust kept; journal logs pre-trade abort clearly (stage=pre_trade_margin_aborted).

## 2026.07.05-001
- Fixed Finam/Alor position display ("pos" column) not showing actual positions.
- Root cause: `_live_symbol_qty_text()` only did exact symbol match. When broker symbol is `FFN6` but metrics cache has `FFN6@RTSX` (with board suffix), position was not found.
- Added partial match logic: strips board suffix (e.g., `@RTSX`) and matches by base symbol.
- Now `FFN6` correctly maps to `FFN6@RTSX` and shows qty=2.

## 2026.06.10-160
- Added Finam and Alor target-direction execution via the shared smart executor path for signals like `2long` / `2short`.
- For Finam/Alor, execution now follows the requested sequential loop: read order book, place one limit order, re-check position, then decide whether another order is still needed.
- Opposite positions are now closed first by actual current position size, then the target side is opened/added using the configured route `qty`.
- Same-side target-direction signals now add to the existing position instead of flattening or replacing it.
- Finam target-direction flows are now routed through `external/smart_order_executor.py` so Finam and Alor share the same stepwise limit-order behavior.

- Added a new `Последние close events` summary section to Effectiveness.
- It groups multiple lot-level `round_trips` that share the same closing signal into one user-readable close event row, with summed qty/gross/fee/net and the count of lots/signals closed.
- This makes flip/close actions like NASDAQ or SPY much easier to inspect before diving into the per-lot round-trip table.

## 2026.05.02-158
- Added a second Effectiveness rebuild mode: `Rebuild today only`.
- This mode first reconstructs the honest starting state at `00:00 MSK` by replaying all earlier fills into `open_lots`, then clears prior derived day outputs and replays only today's fills to rebuild today's `round_trips` and `daily_trade_stats`.
- Kept the full rebuild button as well, so the page now supports both whole-history recovery and a faster current-day-only recalculation with a correct carried-in position state.

## 2026.05.02-157
- Added an Effectiveness page button plus API endpoint to rebuild derived analytics from the stored raw source data on demand.
- The rebuild now replays saved `fills` joined with `executions.request_json`, recomputes `position_effect` using the current semantics, clears derived state (`open_lots`, `round_trips`, `round_trip_fills`, `daily_trade_stats`), and rebuilds it honestly from source records.
- This gives a user-triggered recovery path when semantics change or a live day looks suspicious, without requiring a manual SQLite wipe.

## 2026.05.02-156
- Refined the new fill semantics further for manual reduce flows: `reduce long` / `reduce short` now first consume the existing position, but if fill qty exceeds what was open they flip the remainder into the opposite side instead of dropping it.
- This matches the intended trading meaning of reduce actions with oversize qty: close what exists first, then open the residual as the opposite direction.
- Kept explicit semantic labels (`add long`, `add short`, `reduce long`, `reduce short`) so the Effectiveness page stays debuggable while analytics matching follows real flip behavior.

## 2026.05.02-155
- Refined Effectiveness fill semantics so target-direction adds are no longer treated as ambiguous `primary -> open_or_close` fills.
- Added explicit semantic labels for fills: `add long`, `add short`, `reduce long`, and `reduce short`, alongside the existing `open` and `close` states.
- `add long` / `add short` are now handled as open-only in analytics matching, while `reduce long` / `reduce short` are handled as close-only, preventing cases like SPY where a same-side add could be miscounted as closing an opposite lot.

## 2026.05.02-153
- Added sign-based color highlighting to the Effectiveness page daily aggregates table.
- In `Готовые дневные агрегаты`, both `gross (quote)` and `net (quote)` now render green for positive values and red for negative values, matching the round-trips visual treatment.
- `fee (quote)` remains neutral to avoid implying that higher fee values are good.

## 2026.05.01-152
- Fixed a core analytics lot-book bug where explicit `close` fills could leave residual quantity behind as a brand new open lot when analytics state was desynced.
- `target-close*` fills now only consume opposite open lots and no longer open fresh lots on leftover quantity, while explicit `target-open` fills skip opposite matching and open directly.
- This addresses the SPY-style failure mode where fills existed but the resulting `round-trips` became inconsistent or disappeared because the local lot state had been polluted.

## 2026.05.01-151
- Fixed a remaining journal mismatch where BingX `exec=` / `webhook-destination` request hints could still show `requestSize=... contracts` and `open=contracts` even for target-direction opens that are actually sized in USDT.
- The execution request payloads now carry explicit broker context, and journal unit inference now prefers `openQtyKind` when present.
- Also fixed Bybit target-direction to stop forcing `positionIdx` in one-way mode, which caused `retCode=10001 position idx not match position mode` on symbols like XAUTUSDT.

## 2026.05.01-150
- Fixed journal sizing hints for non-BingX `target-direction` routes so they no longer inherit BingX-style `open=usdt` labeling by mistake.
- Bybit target-direction entries like XAUTUSDT now show `requestSize` and `sizingBasis` in `contracts` when that is the real execution basis, instead of misleading `usdt` text.
- This cleans up the accepted/summary journal rows without changing the actual execution logic.

## 2026.05.01-149
- Hardened the Bybit adapter against `retCode=10002` timestamp drift errors.
- When Bybit returns a server-time mismatch, the router now re-syncs its local time offset from the API response or `/v5/market/time` and automatically retries the request once.
- This specifically addresses intermittent `invalid request, please check your server timestamp or recv_window param` failures like the XAUTUSDT target-direction error.

## 2026.05.01-148
- Normalized Effectiveness timestamps to the user's local timezone, MSK (`Europe/Moscow`), instead of mixing raw `Z` and `+08:00` strings from different sources.
- Latest signal/execution cards, fills time column, and round-trip close times now render in a single `DD-MM-YYYY HH:MM:SS MSK` format.
- Added an explicit note on the page that all times there are shown in MSK.

## 2026.05.01-147
- Added a BingX fee fallback via `/openApi/swap/v2/user/income` with `incomeType=TRADING_FEE` when `allFillOrders` and `allOrders` still return zero commission.
- When income rows are found for the executed order window, the router now allocates the factual fee amount across fills instead of leaving `fee = 0`.
- Polished the fills explanation text so it refers to factual BingX fee/income API data rather than only the `commission` field.

## 2026.05.01-146
- Simplified the Effectiveness `fill qty` unit for BingX swap fills to `cts` instead of repeating the full instrument/base name in every row.
- Updated the fills help text to explain that `cts` is used there intentionally to avoid duplicating the symbol column.

## 2026.05.01-145
- Extended journal rows and execution summaries with explicit quantity units and sizing hints.
- Webhook and quick-order journal entries now carry payload qty units in the main `qty` column when available.
- Destination/summary journal details now include `requestSize`, `sizingBasis`, `fillQtyUnit`, and `quoteUnit`, and target-direction close traces label contract-based quantities explicitly.

## 2026.05.01-144
- Added explicit unit display across the Effectiveness fills and round-trips sections.
- Recent fills now show request size, sizing basis, fill quantity units, price units, notional units, and fee units, plus a short note that fee conceptually comes from notional (`qty × price`) while the exchange API remains the source of truth.
- Round-trip PnL and fee rows now display quote-currency units explicitly instead of bare numbers.

## 2026.05.01-143
- Clarified the Effectiveness fills table so it no longer mixes sizing basis with actual filled asset quantity.
- Added explicit `phase` and `sizing basis` fields to recent fill rows, and relabeled `qty` as actual filled asset quantity while showing notional separately.

## 2026.05.01-142
- Fixed BingX `target-direction` sequencing when an opposite hedge leg already exists: the router now performs an explicit close-sized initial close pass before any target open logic, instead of accidentally starting with an open-sized order.
- Tagged the initial opposite-leg close attempts separately (`target-close-initial`) so analytics and journal traces reflect the real close-then-open order flow.
- Updated target-direction open handling to carry the final effective position side from the actual open pass.

## 2026.05.01-141
- Added a short retry window when fetching BingX post-trade fills/fees from `allFillOrders` and `allOrders`, to handle exchange-side lag where trade history is not immediately visible right after execution.
- Kept polling-delta fills only as the final fallback when BingX still does not expose the real fee rows after the retry window.

## 2026.05.01-140
- Added BingX commission/fill retrieval from the real futures API: primary source is `/openApi/swap/v2/trade/allFillOrders`, with `/openApi/swap/v2/trade/allOrders` as a fallback when detailed fill rows are unavailable.
- Updated BingX execution analytics to prefer actual fill rows and actual fee amounts from API responses instead of inferring commission from order polling snapshots.
- Normalized BingX fee signs so negative exchange fee values are stored as positive commission costs in analytics.

## 2026.05.01-139
- Replaced the disabled `/effectiveness` stub with a lightweight page that loads a static shell and fetches a small JSON overview from SQLite on demand.
- Added `/api/effectiveness-overview` so the page can show linked counters, the latest signal/execution, recent fills, recent round-trips, and precomputed daily aggregates without rebuilding analytics.
- Added incremental `analytics_counters` tracking so the page can show table growth without full-table recounts on every request.
- Added Effectiveness links to the admin/settings navigation.

## 2026.05.01-138
- Added a new SQLite analytics layer in `app/analytics.py` with linked `signals`, `executions`, `orders`, `fills`, `open_lots`, `round_trips`, `round_trip_fills`, and `daily_trade_stats` tables for durable trade economics analysis.
- Hooked analytics writes into the normal execution path without startup backfill: server startup only initializes the schema, while new executions append incrementally from live data.
- Extended BingX maker execution logging to persist per-attempt observed fill parts, timestamps, average fill price, and commissions so later lot-size and commission analysis uses real execution fragments instead of theoretical quotes.
- Added `WEBHOOK_ROUTER_ANALYTICS_DB_PATH` setting and included `app/analytics.py` in build/patch packaging.

## 2026.04.30-137
- Removed the remaining patch 132 effectiveness payload overhead from `app/server.py`: journal writes no longer duplicate `tradeSummary` request/result/legs blobs on every execution record.
- Dropped the unused effectiveness parsing/cache scaffolding left behind after the page was disabled, reducing request-path and journal-side overhead without touching execution logic.
- Kept `/effectiveness` as an explicit disabled stub page until a separate safe redesign lands.

## 2026.04.28-131
- Fixed BingX target-direction hedge detection for non-index symbols like GOLD: target-direction now always checks/forces dual-side position mode and runs the close-opposite-before-open flow, instead of silently falling back to a plain maker open order.

## 2026.04.28-130
- Fixed server startup regression in 129 by importing `Decimal` for journal payload sanitization.

## 2026.04.28-129
- Journal entries are now sanitized before JSON encoding, so diagnostic payloads with `Decimal` values no longer degrade into stringified blobs and raw BingX state can be inspected reliably.
- Added full raw BingX position payload snapshots (`positionPayload*Raw`) around target-direction close/open phases to debug cases where `get_positions(symbol)` appears to miss an existing opposite leg.

## 2026.04.28-127
- Reverted the incorrect BingX `target-direction` idempotency change: repeated same-direction signals must still increase the existing target-side leg.
- Continued hardening of target-direction close/reconcile flow remains in place; repeated signals should only fail when an opposite leg cannot actually be flattened.
- Added raw per-symbol BingX position row snapshots to execution journaling before close, after close, before target open, and after target open to catch partial or delayed `get_positions()` responses.
- Fixed journal/error classification so broker API failures like Bybit `retCode != 0` are recorded as `execution_error` instead of misleading `placed` successes.
- Added Bybit target-direction flip handling: the router now inspects live positions, closes the opposite leg with a reduce-only market order on the proper `positionIdx`, then opens/increases the target-side leg instead of sending a blind one-step order.
- Hardened BingX maker repost loop against live hanging orders: `PENDING` is now treated as a cancel-required state, and the router verifies cancel outcome instead of silently leaving a stray open order on the book.
- Fixed a critical BingX target-direction close-retry bug: remaining opposite-leg close passes now use the true close side and close `positionSide`, instead of accidentally retrying toward the target side and turning a flip into a stray maker open order.

## 2026.04.28-126
- Hardened BingX target-direction execution against fractional-contract drift by carrying close-leg remaining quantities as `Decimal` buckets and quantizing close retries upward to executable contract precision.
- Added an explicit flat-before-open gate plus final post-open position reconcile, so directional execution now fails if the opposite leg still exists or if the target leg does not become the only live side.
- Added depth-aware price planning metadata from BingX order book and surfaced it in execution logs; current placement still reposts limits, but now records whether visible depth covered the requested size for later tuning/splitting.

## 2026.04.27-125
- Fixed BingX target-direction execution so opposite-leg close is retried against the live remaining position until the actual opposite side reaches zero.
- Kept BingX semantics explicit: opposite-leg closing is done in contracts, while target-direction open is executed in USDT.
- Extended BingX journal details with target-direction close/open pass diagnostics (`targetClosePasses`, `targetOpenPasses`, `closeStillOpenQty`, `targetOpenQtyKind`).

## 2026.04.26-124
- Fixed a real Python scoping bug in BingX execution: inner reassignment of `open_qty_kind` inside `_run()` made earlier references raise `UnboundLocalError` on step-side quick orders.
- Renamed the target-direction open leg variable to keep routed quick-order `qty/qtyKind` behavior from 123 intact while eliminating the scope collision.

## 2026.04.26-123
- Fixed BingX execution regression in non-target-direction quick orders where `openQtyKind` could be referenced before initialization.
- Preserved the 122 semantics: quick-order fixed `qty` still comes from route, and request `qtyKind` still follows the routed destination.

## 2026.04.26-122
- Fixed BingX quick-order target-direction semantics so request `qtyKind` stays `usdt` when the routed destination is configured that way.
- Preserved `route.qty` as the source of truth for final request quantity while still keeping `openQtyKind` explicit for prepare/open stages.

## 2026.04.26-121
- Fixed BingX target-direction execution to preserve routed fixed `qty` and `qtyKind` instead of overwriting them from the incoming webhook payload.
- `openQtyKind` now remains separate, so target-direction flows can still open in quote mode when configured without corrupting the logged/requested final qty.

# Changelog

## 2026.04.17-59
- Added BingX split-tunnel helper scripts for macOS and Linux so BingX hosts can be routed outside a full-tunnel VPN without changing the rest of the system traffic.
- Documented the BingX network-routing approach in `README.md`, including the macOS host-route method and the Linux combination of host routes plus optional `BINGX_BIND_INTERFACE`.
- Included the new split-tunnel scripts in build and patch packaging so the routing helpers ship with the deployed patch.

## 2026.04.17-58
- Added first-class BingX Perpetual broker support through a dedicated adapter and execution path, without routing BingX orders through the legacy smart executor.
- BingX execution is limit-only: `market` mode is rejected, one signal produces one order, and when no explicit price is provided the router reads the top of book and uses best ask for `buy` or best bid for `sell`.
- Added BingX admin/config wiring: env/settings fields, broker defaults for older routing configs, lookup sync from BingX contracts, connection test, live balance/position metrics, quick-order support, and patch/build packaging for the new adapter.

## 2026.04.17-57
- Restricted `smart_order_executor` to limit-only operation. `use_limit=false` now fails fast with an explicit error instead of attempting any market-order path.
- Kept the corrected one-signal-one-order model from `2026.04.17-56`: one incoming signal reads the book once, takes the best current price for the side, and places exactly one limit order.
- This supersedes `2026.04.17-56`, which still carried an unnecessary market-order branch.

## 2026.04.17-56
- Removed the incorrect split-order model from `smart_order_executor`: one incoming signal now produces exactly one broker order.
- Limit execution now reads the live order book once for that one order, takes the best current level for the side (`buy` -> best ask, `sell` -> best bid), and places a single limit order at that price.
- Market execution now actually uses market order methods instead of silently reusing limit-order placement logic.
- This supersedes `2026.04.16-55`, which still assumed one signal could fan out into multiple internally generated orders.

## 2026.04.16-55
- Refined Alor smart limit placement for split orders: before each child limit order the router now re-reads the live order book and recalculates the target limit price from the fresh best bid/ask.
- Split logic now divides only by quantity; price is no longer precomputed once for the whole batch and then reused for later child orders.
- This supersedes `2026.04.16-54`, because child orders must track the moving book instead of reusing a stale earlier level.

## 2026.04.16-54
- Corrected Alor NG price normalization: NG now uses `0.001` tick size instead of the incorrect `0.005` assumption.
- Removed the midpoint pricing logic for smart limit orders. The router now takes the best current book level directly for the requested side instead of averaging bid/ask.
- Removed split-order price drifting: split child orders now keep the same selected book price instead of shifting each child by ±0.1%.
- This supersedes `2026.04.16-53`, which fixed the `symbol` NameError but still preserved the wrong pricing model.

## 2026.04.16-53
- Fixed the Alor smart-order regression that still raised `name 'symbol' is not defined` during orderbook analysis for maker executions.
- `SmartOrderExecutor.analyze_orderbook()` now explicitly accepts `symbol` and uses the real routed instrument when rounding bid/ask prices to valid Alor tick sizes.
- This is the patch to deploy for the current NG/Alor execution failure (`NGJ6` -> `NG-4.26`).

## 2026.04.15-52
- Fixed all syntax errors in Alor order processing: removed escape characters from function calls and definitions.
- Completed correction of split_order function signature and usage throughout the codebase.
- All price validation functions now work correctly with proper symbol parameter handling.

## 2026.04.15-51
- Fixed critical syntax error in Alor order processing: removed erroneous escape characters from function signatures.
- Corrected split_order function definition to properly compile and execute.
- Resolved compilation issues that prevented patch application.

## 2026.04.15-50
- Fixed syntax error in Alor order processing: resolved escape character issues in function signatures.
- Corrected split_order function to properly handle symbol parameter for price validation.
- Ensured all price adjustments now correctly use symbol-specific tick size validation.

## 2026.04.15-49
- Fixed critical bug in Alor order processing: resolved 'symbol not defined' error in price rounding function.
- Corrected split_order function signature to properly accept symbol parameter for price validation.
- Ensured all price adjustments now correctly use symbol-specific tick size validation.

## 2026.04.15-48
- Fixed Alor limit order price validation: corrected logic to ensure prices conform to exchange tick sizes.
- Enhanced order placement to validate and adjust prices from orderbook before sending to Alor.
- Resolves "price not multiple of minimum step" errors that occurred when placing limit orders.

## 2026.04.15-47
- Fixed Alor limit order price precision: added automatic rounding to correct tick sizes to prevent "price not multiple of minimum step" errors.
- Implemented `_round_alor_price()` helper function that adjusts prices for specific symbols like NG futures (0.005 tick size).
- Resolves issue where Alor would reject limit orders due to incorrect price formatting.

## 2026.04.15-46
- Fixed Schwab quick-order result semantics: `REJECTED/CANCELED/EXPIRED` no longer appear as `accepted`; they now return error state in UI and journal.
- Added explicit rejected-state badge in the position cell: pending orders still show yellow `WORK`, but rejected Schwab orders now show red `REJ`.
- Kept the reject detail text in the broker cell so pending/rejected order outcomes remain readable without opening the journal.

## 2026.04.15-45
- Added transient Schwab pending-order state to broker metrics: when the latest Schwab order is created but not filled, the UI now shows `WORK` in `pos` with a yellow badge instead of leaving the field blank.
- Enriched Schwab quick-order handling so pending statuses like `WORKING` / `QUEUED` survive into the metrics refresh path until a real position appears.
- Replaced disabled broker controls in the top manual add-ticker row with compact broker info cards showing local time, local session status, working hours, markets, target, and live/dry-run sync mode.

## 2026.04.15-44
- Added immediate Schwab order lookup after successful quick-order placement so the result includes `order_status` alongside `order_id`.
- Changed Schwab quick-order semantics from false `ok` to `accepted` when the broker created the order but the status is not yet filled/executed.
- Surfaced Schwab `order_status` in journal/details and quick-order flash messages, making pre-market or pending orders visible instead of looking completed.

## 2026.04.15-43
- Improved Schwab quick-order confirmation: capture `order_id` and `Location` from successful Schwab `place_order` responses, and include the order ID in journal details so accepted orders are traceable.
- Fixed Schwab broker metrics sync to request account positions explicitly, so the admin UI `pos` field can reflect actual Schwab holdings instead of staying blank due to missing positions data.
- Clarified the operational meaning of Schwab `201`: accepted order creation, not guaranteed fill, so UI/journal now have better evidence for follow-up checks.

## 2026.04.15-42
- Tightened Schwab quick-order status handling so journal/UI only show `ok` on explicit successful broker HTTP status, and journal details now keep the Schwab status code for visibility.
- Fixed narrow-browser admin layout so margin/GO hints no longer spill into the next broker cell and block `buy` clicks.
- Changed the top manual row to be ticker-only: broker cells stay inactive until the ticker is added to the list, then broker routing is edited on the normal row.

## 2026.04.15-41
- Added a manual first row under the broker header so a user can create a new routing rule without waiting for an incoming webhook ticker.
- The manual row has a master checkbox in the ticker cell to activate the row, then per-broker symbol/venue/qty inputs work through the same lookup syntax and `Save` flow as normal rows.
- Saving the manual row creates a regular UI-managed route and reloads the page so the new ticker appears in the standard table immediately.

## 2026.04.15-40
- Fixed a UI render crash introduced after 2026.04.15-39: the admin page referenced `margin_symbol` before assignment while resolving displayed broker position qty.
- This crash surfaced as `502 Bad Gateway` after successful login because nginx could not reach a healthy response from the Python app when rendering the main UI.
- No behavior change beyond restoring the admin page after login.

## 2026.04.15-39
- Refined default qty seeding for newly discovered tickers: when no routing rule exists yet, broker-synced open position size can seed the default qty shown for editing.
- Preserved the post-save behavior from the previous fix: once a route exists, live broker position data no longer overwrites the saved order qty semantics.
- This matches the intended workflow: discover a new ticker, start from the live open position, adjust if needed, then save and continue with stable route-managed qty.

## 2026.04.15-38
- Fixed quick-order default qty seeding so broker-synced live positions no longer populate the saved order size. Only real observed webhook payloads can seed default order qty for new tickers.
- Improved UI position lookup by checking multiple symbol candidates (`symbol`, `ticker`, margin symbol) before leaving the broker position field empty.
- This prevents open positions discovered from the broker from masquerading as quick-order size while making the position field more reliable for non-hooked holdings.

## 2026.04.15-37
- Fixed journal details line breaks in the web UI by rendering formatted detail separators as real HTML `<br>` line breaks instead of relying on plain newline preservation.
- This keeps raw jsonl logs unchanged while making `payload`, `request`, `result`, `error`, and `body` sections visibly stacked in the journal page.

## 2026.04.15-36
- Improved journal detail readability in the web UI: `payload`, `request`, `result`, `error`, `route`, `exec`, and `body` sections now render on separate lines instead of one long collapsed string.
- Added wrapped, preformatted details cells in the journal so multiline broker errors remain readable without changing the raw jsonl log format.

## 2026.04.15-35
- Fixed the UI quantity semantics mismatch: the visible small field in each broker cell now represents current broker position only and is no longer saved as the route order size.
- The quick-order qty field between `buy` / `sell` is now the persisted order size for the broker route, so `Save` locks in the same qty that manual quick orders use.
- New / unseen tickers now seed their default order qty from the last observed webhook payload qty instead of silently falling back to unrelated live position data.

## 2026.04.15-34
- Fixed Finam order placement to use the current REST schema (`symbol`, `side`, `quantity`, `type`, `timeInForce`) instead of the obsolete `securityBoard` / `securityCode` / `buySell` payload.
- Added Finam symbol normalization so routes that still store `symbol=NGJ6` with `exchange=RTSX` are sent to the API as `NGJ6@RTSX`, matching Finam's expected `ticker@mic` format.
- This should eliminate the misleading `Ticker must not be empty` error for valid futures routes and let Finam reach actual broker-side validation/execution.

## 2026.04.15-33
- Fixed webhook journal status handling for workspace-executor brokers like Alor: list-shaped execution results no longer crash the background worker with `'list' object has no attribute 'get'`.
- Multi-destination routes are no longer written as combined journal rows on `accepted` or worker-fallback errors. Each destination now gets its own journal row, so `alor, finam` mixed lines are eliminated.
- Destination execution is now sequential instead of concurrent, matching the expectation that separate broker rules should be processed one after another.

## 2026.04.14-32
- Fixed a queue worker reliability hole: unexpected exceptions inside webhook background processing no longer kill the worker thread silently.
- Added an immediate `accepted` journal entry at webhook enqueue time, so a signal is visible in the journal even before broker execution starts.
- Added fallback worker error logging for queued jobs that fail before normal execution journaling, preventing silent drops where `/webhook` returns 202 but nothing reaches the brokers or journal.

## 2026.04.14-30
- Fixed Finam live execution default: Finam destinations no longer fall back to `dryRun=true` unless the route or payload explicitly requests dry-run.
- Fixed Alor exchange normalization for the embedded smart executor: legacy `FORTS` routing values are now normalized to `MOEX` before orderbook/order calls, so the Alor OpenAPI no longer rejects the exchange value in this path.
- This should restore the intended behavior for mixed Alor+Finam fan-out routes: Alor reaches the real execution path, Finam no longer silently stays in simulation mode.

## 2026.04.14-29
- Fixed journal fan-out logging: multi-destination webhook executions no longer create one mixed summary execution row across several brokers.
- For fan-out routes, execution rows are now written only per destination/broker so each broker keeps its own status, request, and error context.
- Summary `webhook` rows remain only for single-destination execution cases or true top-level execution failures.

## 2026.04.14-28
- Added calm journal row highlighting for `server-start` so restart boundaries are immediately visible in the log view.
- Added a separate subtle background for `error` / `execution_error` style rows so failures stand out without turning the journal into a noisy alarm board.
- Kept normal `executed` / `dry_run` rows on the default background so the eye is drawn to restart and failure boundaries first.

## 2026.04.14-27
- Moved webhook execution off the request thread: `/webhook` now returns immediately with HTTP 202 and queued job metadata while background workers execute broker routes.
- Switched route execution to concurrent per-destination tasks with hard timeouts so one slow broker no longer blocks the entire webhook or the main HTTP loop.
- Added periodic background broker metrics/position sync and automatic publishing of live broker symbols into observed tickers so externally opened positions show up in the admin UI after refresh/reload.
- Server now runs with `ThreadingHTTPServer`, background webhook workers, and richer `/healthz` runtime info (`queueDepth`, `metricsUpdatedAt`).

## 2026.04.14-26
- Made fan-out webhook summary status honest: the top-level webhook result now reflects `executed`, `dry_run`, or `partial_error` based on per-destination outcomes instead of pretending the whole multi-broker run was a single uniform success/failure.
- This complements the per-destination journal split so mixed broker outcomes are visible both in detail rows and in the summary status.

## 2026.04.14-25
- Split fan-out webhook execution logging into separate journal entries per destination.
- In addition to the summary `webhook` row, the journal now writes `webhook-destination` rows so Alor/Finam/Bybit/etc. results no longer collapse into one mixed status line.

## 2026.04.14-24
- Improved deep broker error diagnostics for the embedded Alor/Finam smart executor.
- HTTP failures now include the execution stage (`auth`, `orderbook`, `order`, etc.) and a response body fragment, so cases like insufficient funds/margin should surface in the journal instead of collapsing into bare `Orderbook failed: 400`.

## 2026.04.14-23
- Added automatic per-broker execution debug logging into webhook journal entries.
- Webhook journal `details` now include the payload, materialized route fragment, and broker-separated request/error context so live debugging no longer requires manual scripts on the server.

## 2026.04.14-22
- Extended broker `sync` so it now also tries to load live lookup symbols/venues into broker config instead of only running a connection test.
- Added initial live instrument universe loading for Bybit, Alor, and Finam; lookup lists are merged into `routing.json` and then reused by the admin UI.
- Schwab lookup sync is still marked not supported yet.

## 2026.04.14-21
- Changed admin UI/save defaults so broker symbol/venue are populated from the instrument catalog first, not blindly from the raw webhook ticker.
- New or updated routes now prefer broker-specific catalog mappings (for example `NGJ6` -> `NG-4.26` on Alor) when present.

## 2026.04.14-20
- Added journal entries for UI routing changes (`routing-save`) so creating/updating/removing a mapping is visible in `/journal`.
- Added UI route activity timestamps (`uiCreatedAt`/`uiUpdatedAt`) and changed row sorting so active/recently-touched tickers stay at the top while stale/no-routing rows sink downward.

## 2026.04.14-19
- Added the first broker-specific instrument catalog hint layer in the admin UI.
- Each broker cell now computes nearest catalog candidates from `config/instruments.json` and shows the best current suggestion/hint (including proxy/manual-review/fallback markers) instead of an empty subhint.

## 2026.04.14-18
- Fixed the new centralized settings layer for boolean defaults: `ALOR_ALLOW_MARGIN` now defaults/render-saves as `true` instead of appearing as `false` when unset.
- Empty bool inputs now fall back to the field default instead of silently normalizing to `false`.

## 2026.04.14-17
- Refactored settings render/save flow to use a single shared settings registry instead of ad-hoc field wiring in multiple places.
- Removed the special `BYBIT_BIND_INTERFACE` shadow-field hack and added save read-back verification so the UI no longer claims success if env values were not actually persisted.
- New settings like `ALOR_ALLOW_MARGIN` now go through the same centralized render/save path as the rest.

## 2026.04.14-16
- Made Alor `allowMargin` configurable through settings/UI via `ALOR_ALLOW_MARGIN=true|false`.
- Wired the Alor executor to read that env setting instead of hardcoding `allowMargin: true`.

## 2026.04.14-15
- Added broker-specific `allowMargin: true` to Alor order payloads in the embedded smart executor.
- This applies only to Alor order requests and is not used for Bybit, Finam, or Schwab.

## 2026.04.14-14
- Expanded webhook journal diagnostics: invalid JSON, missing fields, route-not-found, and execution results now include the accepted payload/raw body snippet in `details`.
- This makes it easier to see what TradingView actually sent when a webhook is malformed or routed unexpectedly.

## 2026.04.14-13
- Applied the quick-qty rule consistently across broker cells: per-cell quick qty is authoritative, row-level default qty is fallback only.
- Prevented broker metrics refresh from overwriting a manually entered quick qty with the row-level default when the quick input is not focused.

## 2026.04.14-12
- Fixed Bybit POST signing so the signed payload string matches the actual JSON body sent on order placement.
- Fixed quick-order quantity source: the per-cell quick qty input now takes priority over the row-level default qty field.

## 2026.04.14-11
- Fixed quick-order UX/status so it no longer reports `ok` blindly when the broker-level response is actually a reject/error.
- Quick-order journal entries now record broker-level execution errors in `details` and use `execution_error` instead of unconditional `ok`.
- Live broker-cell lookup now uses the current symbol input value instead of only the stale `data-broker-symbol` attribute.

## 2026.04.14-10
- Added an explicit fallback save path for `BYBIT_BIND_INTERFACE` using a shadow hidden field copied on form submit.
- This is a targeted workaround for the still-unreliable browser submit behavior on the settings page for that field.

## 2026.04.14-09
- Fixed invalid nested forms on the settings page by moving backup forms outside the main settings save form.
- This addresses settings fields that were still not reliably persisting (including `BYBIT_BIND_INTERFACE`) despite prior blur-on-submit handling.

## 2026.04.14-08
- Fixed settings form submit behavior so the currently focused field is blurred/committed before save; this fixes cases where freshly typed values (including `BYBIT_BIND_INTERFACE`) were reset or not saved unless Enter/blur happened first.

## 2026.04.14-07
- Added configurable `BYBIT_BIND_INTERFACE` setting and settings UI field.
- Taught `bybit_adapter.py` to send Bybit requests through a specific Linux interface using an interface-bound HTTP adapter.
- Extended Bybit sync diagnostics to show the bound interface in journal/details when used.

## 2026.04.14-06
- Fixed Finam sync diagnostics regression: imported `FINAM_ACCOUNT_ID` into `server.py` so `settings-sync` no longer fails with `name 'FINAM_ACCOUNT_ID' is not defined`.

## 2026.04.14-05
- Generalized broker sync diagnostics for all brokers: `settings-sync` journal entries now prefer structured `details`, not just `text`.
- Added richer sync details for Alor, Bybit, Finam, and Schwab so failed/ok checks are easier to diagnose from the journal.

## 2026.04.14-04
- Improved Bybit broker sync diagnostics: journal/details now include HTTP status, retCode, retMsg, and raw response fragment when sync fails.

## 2026.04.14-03
- Fixed broker `sync` buttons to submit reliably from the settings page form.
- Journal now displays timestamps in local/server time format instead of raw UTC ISO strings.
- Replaced newly added UTC timestamp writes with a shared `_utcnow_iso()` helper.

## 2026.04.14-02
- Extended journal table to show version, server hash, and details columns.
- Improved `server-start` journal entries to include build-related startup details (`builtAt`, `fileCount`, pid, listen address).
- Regenerated build manifest for the updated server build.

## 2026.04.14-01
- Added journal visibility for invalid webhooks (`invalid_json`, `missing_fields`).
- Added journal entries for settings saves (`settings-save`) and broker sync tests (`settings-sync`).
- Added journal entry for server start (`server-start`).
- Added build/version infrastructure: `VERSION`, `BUILD.json`, and build manifest generator.
- Planned surfacing of build info in UI, `/healthz`, and startup journal.
