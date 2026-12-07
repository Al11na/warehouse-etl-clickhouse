# «Склад» — первичная и инкрементальная загрузка

## Какую пару использует стенд

В стенд включены `01_oltp_schema_2.sql` и `generator-.py`. Генератор передаёт технические даты для документов и движений и устанавливает модельное время для справочников через `wh.sim_now`. Это согласуется с функцией `wh.fn_now()` в схеме и полезно для следующего шага с инкрементом.

## Запуск

Нужен работающий Linux Engine в Docker Desktop. Откройте PowerShell в этой папке и выполните команды по порядку.

```powershell
docker compose up -d --wait postgres clickhouse
docker compose build runner
docker compose run --rm runner python generator-.py --seed 42 init --apply-ddl 01_oltp_schema_2.sql --years 0.10 --end-date 2026-10-31 --movements 1500 --warehouses 2 --suppliers 12 --customers 30 --products 80
docker compose run --rm runner
```

Третья команда пересоздаёт схему `wh` внутри PostgreSQL этого стенда. При повторной проверке ETL на уже сгенерированных данных достаточно последней команды. Стенд не публикует порты баз на Windows. Параметр `--movements` задаёт целевой объём, фактическое количество показывает генератор.

## Что проверяет загрузка

Из согласованного снимка PostgreSQL ETL извлекает таблицу `wh.movement` с кодом и направлением типа движения. В `warehouse_dwh.stg_movement` сохраняются исходный ключ, номер пакета, время извлечения и время изменения. До построения факта ETL проверяет число строк и направляет движения с ошибками в карантин. Затем пересоздаёт `warehouse_dwh.fact_movement` с датой движения, количеством со знаком и стоимостью операции. Денежные и количественные показатели хранятся как Decimal.

Успешный запуск печатает число строк, суммы количества, количества со знаком и стоимости отдельно по поступлениям и отгрузкам. При совпадении итогов ETL выводит `Accepted PostgreSQL and ClickHouse totals match.`, сверяя только движения, прошедшие проверки. Первичная загрузка строит пробную таблицу фактов целиком.

В пробном прогоне генератор создал 1 516 движений за 36 дней. Первичная загрузка завершилась успешной сверкой PostgreSQL и ClickHouse.

## Инкремент и демонстрация на защите

Для уже загруженного стенда начните с пересборки runner. Команду `init --apply-ddl` повторять не нужно.

1. Соберите обновлённый скрипт и создайте новые события с исправлениями цен в существующих движениях. В выводе генератора ищите `rows_movement` и `movement_price_corrected`. Количество исправлений зависит от набора строк.

   ```powershell
   docker compose build runner
   docker compose run --rm runner python generator-.py --seed 42 increment --days 3 --corrections 15
   ```

2. Загрузите инкремент со сверкой.

   ```powershell
   docker compose run --rm runner python initial_load.py --incremental --verify
   ```

   `watermark` — максимальное `source_modified_at` в опубликованном факте. PostgreSQL отдаёт движения с `modified_at >= watermark`. Граничная отметка включена на случай, если несколько записей имеют одинаковое время изменения. Пары `(movement_id, source_modified_at)`, которые уже есть в факте, пропускаются. Новый ID добавляется, а существующий ID с новой версией заменяется. `rows_read` включает перечитанные граничные строки, `rows_loaded` — только применённые версии. `inserted` и `updated` показывают, сколько из них было добавлено и сколько заменено.

3. Выполните запрос в ClickHouse и затем повторите шаг 2 без генерации новых событий. Снова выполните тот же запрос. При повторе ожидаются `rows_loaded=0 inserted=0 updated=0`, прежние итоги и одинаковые значения `rows` и `unique_ids` в обоих запросах.

   ```powershell
   docker compose exec clickhouse clickhouse-client --user warehouse --password warehouse_local --query "SELECT count() AS rows, uniqExact(movement_id) AS unique_ids, sum(signed_quantity) AS net_quantity, sum(amount) AS total_amount FROM warehouse_dwh.fact_movement"
   ```

В учебном стенде из PostgreSQL извлекается только диапазон изменений, а в ClickHouse при наличии изменений собирается кандидат из новых версий и прежних строк, которых пакет не затронул. После проверки уникальности ID кандидат публикуется атомарной заменой таблиц. До публикации отметкой остаётся максимум старого факта. Флаг `--verify` дополнительно считает полные агрегаты PostgreSQL для демонстрации и сравнивает их с ClickHouse.

Этот режим загружает движения последовательно с генерацией. Он предполагает, что изменения получают новую отметку `modified_at` и не приходят задним числом раньше уже опубликованной отметки. Удаления строк и изменения справочников отдельно от движений в этом режиме не отслеживаются.

## Проверки качества и карантин

ETL проверяет количество, цену, дату, тип движения и соответствие проведённому документу. Совпадение времени, типа, склада, товара, контрагента, количества и цены помечает повторную запись с большим ID как предполагаемый дубль. Для каждой затронутой пары склад × товар ETL проверяет остаток на момент отгрузки по движению запасов в порядке даты и ID. Операции, которые уже были отклонены, не меняют расчётный остаток. В `reject_reason` записывается первая найденная причина.

`warehouse_dwh.quarantine_movement` сохраняет исходные поля движения, код причины, время извлечения и номер первого пакета, обнаружившего эту версию. Повторное чтение той же пары `source_id, source_modified_at` не добавляет новую запись в карантин. `rows_rejected` показывает число отклонённых строк среди прочитанных в текущем запуске. Оно может включать уже зарегистрированные версии. Если новая версия движения, ранее присутствовавшего в факте, отклонена, ETL исключает этот ID из факта и показывает его в `removed_from_fact`.

### Показ на защите

На учебном наборе выполните команды из папки проекта. Генератор добавит обычные движения и намеренные ошибки прямо в PostgreSQL. Используйте генерацию ошибок один раз на демонстрацию. Параметр `--bad-rows` запрашивает число примеров, фактическое число печатается в `bad_rows_injected`.

```powershell
docker compose build runner
docker compose run --rm runner python generator-.py --seed 42 increment --days 2 --bad-rows 11
docker compose run --rm runner python initial_load.py --incremental --verify
```

Покажите `rows_loaded` и `rows_rejected`, затем выведите карантин вместе с признаком присутствия ID в факте. Для новых ошибочных движений этого прогона значение `in_fact` должно быть равно 0.

```powershell
docker compose exec clickhouse clickhouse-client --user warehouse --password warehouse_local --query "SELECT source_id, movement_type, quantity, unit_price, reject_reason, batch_id, source_id IN (SELECT movement_id FROM warehouse_dwh.fact_movement) AS in_fact FROM warehouse_dwh.quarantine_movement ORDER BY source_id FORMAT PrettyCompact"
```

Можно показать повторный запуск без генерации и сравнить число записей и число уникальных версий в карантине.

```powershell
docker compose exec clickhouse clickhouse-client --user warehouse --password warehouse_local --query "SELECT count() AS rows, uniqExact(tuple(source_id, source_modified_at)) AS unique_versions FROM warehouse_dwh.quarantine_movement"
```

Инкремент продолжает использовать максимальное время изменения опубликованного факта. Если отклонённая версия новее всех принятых, ETL может прочитать её снова до поступления более новой корректной записи. Повторная запись карантина при этом исключается.

## Витрины оборотов и остатков

Обе витрины имеют зерно **день UTC × склад × товар**. Они созданы как обычные представления ClickHouse и читают опубликованный факт при запросе. После каждого успешного ETL результаты автоматически учитывают изменения. Карантин в расчётах не участвует.

- `mart_daily_turnover` содержит дни с движениями. Показывает количества и суммы прихода и расхода, чистое изменение запасов, количество операций и средневзвешенную цену по количеству. `total_amount` складывает стоимости приходов и отгрузок.
- `mart_daily_stock` строит календарь для каждой наблюдаемой пары склад × товар от первого движения до последней даты в факте. За исходный баланс берётся ноль перед первым наблюдаемым движением. Конечный остаток равен накопленной сумме приходов минус отгрузки. В дни без операций остаток переносится с предыдущего дня, а приход и расход равны нулю. Остаток на текущую календарную дату за пределами истории витрина не рассчитывает.

Зарегистрируйте витрины и выполните проверки из папки проекта. В текущем стенде повторная генерация, пересборка runner и перезапуск ETL для этого не требуются.

```powershell
Get-Content -Raw .\marts.sql | docker compose exec -T clickhouse clickhouse-client --user warehouse --password warehouse_local --multiquery
Get-Content -Raw .\verify_marts.sql | docker compose exec -T clickhouse clickhouse-client --user warehouse --password warehouse_local --multiquery --format PrettyCompact
```

Ожидается `turnover_matches=1`, `stock_pairs_with_mismatch=0`, `pairs_with_calendar_errors=0` и `carry_errors=0`. Для набора после загрузки 1 765 движений ожидаются 14 543 единицы прихода, 10 488 единиц расхода, 4 055 единиц чистого изменения запасов и 85 313 356,65 суммарной стоимости операций. Остатки сверяются отдельно для каждой пары склад × товар.

На защите сначала покажите последние дни оборотов. Затем покажите пример дня без движения, когда товар оставался на складе. Первая строка запроса покажет ID склада и товара, по которым можно отфильтровать обе витрины для детального разбора.

```powershell
docker compose exec clickhouse clickhouse-client --user warehouse --password warehouse_local --query "SELECT day, warehouse_id, product_id, received_qty, shipped_qty, movement_count, total_amount FROM warehouse_dwh.mart_daily_turnover ORDER BY day DESC, warehouse_id, product_id LIMIT 10 FORMAT PrettyCompact"
docker compose exec clickhouse clickhouse-client --user warehouse --password warehouse_local --query "SELECT day, warehouse_id, product_id, opening_qty, received_qty, shipped_qty, closing_qty FROM warehouse_dwh.mart_daily_stock WHERE received_qty = 0 AND shipped_qty = 0 AND closing_qty > 0 ORDER BY day DESC, warehouse_id, product_id LIMIT 5 FORMAT PrettyCompact"
```

## 10 аналитических запросов

Папка `analytics` содержит отдельный SQL-файл для каждого вопроса. Запросы читают факт и витрины ClickHouse. Даты берутся из загруженной истории.

| № | Запрос | Что показывает |
|---|---|---|
| 01 | `01_top_products.sql` | 10 наиболее отгружаемых товаров по количеству единиц. Дополнительно видны приход и число операций. |
| 02 | `02_slow_products.sql` | Товары с минимальным расходом среди тех, которые поступали на склад. Включает товары с нулевыми отгрузками. Процент расхода к приходу считается за весь загруженный период. |
| 03 | `03_daily_flow.sql` | Приход и расход за последние 14 дней истории. Оконная функция `lagInFrame` берёт расход предыдущего дня, чтобы показать абсолютное изменение. |
| 04 | `04_weekday_pattern.sql` | Среднесуточный приход и расход по дням недели, где 1 — понедельник. Число наблюдений помогает оценить вывод на короткой истории. Дни без операций входят в среднее. |
| 05 | `05_average_operation.sql` | Среднее количество и стоимость одной позиции движения отдельно для поступлений и отгрузок. |
| 06 | `06_monthly_price.sql` | Средневзвешенная цена отгрузки по месяцам для пяти активно отгружаемых товаров, у которых есть минимум два месяца наблюдений. `lagInFrame` сравнивает цену с предыдущим месяцем, в котором были отгрузки этого товара. |
| 07 | `07_suppliers.sql` | 10 поставщиков с наибольшей суммой поступлений. Для каждого видны число позиций, ассортимент, дни поставок и количество единиц. |
| 08 | `08_stock_history.sql` | Остатки на начало и конец последних 14 дней для пары склад × товар с наибольшей отгрузкой. По последней дате виден остаток на конец загруженной истории. |
| 09 | `09_shortage_risk.sql` | Пары склад × товар, которым хватит запаса не более чем на 3 дня при сохранении среднего расхода за 7 дней. Оконная функция считает расход с учётом дней без операций. В расчёт входят пары с полным окном и положительным средним расходом. |
| 10 | `10_compare_weeks.sql` | Сравнение двух последовательных семидневных периодов по каждому складу. При нулевой отгрузке в предыдущем периоде процент изменения пуст. |

Запустить один запрос из PowerShell, например сравнение цен:

```powershell
Get-Content -Raw .\analytics\06_monthly_price.sql | docker compose exec -T clickhouse clickhouse-client --user warehouse --password warehouse_local --format PrettyCompact
```

Запустить все 10 по порядку:

```powershell
Get-ChildItem .\analytics\*.sql | Sort-Object Name | ForEach-Object {
    Write-Host $_.Name
    Get-Content -Raw -LiteralPath $_.FullName | docker compose exec -T clickhouse clickhouse-client --user warehouse --password warehouse_local --format PrettyCompact
    if ($LASTEXITCODE -ne 0) { throw "Query failed for $($_.Name)" }
}
```

Для короткой защиты покажите запросы **03, 08, 09**. Сначала сравните отгрузку дня с предыдущим днём. Затем по строкам остатков покажите арифметику «остаток на начало + приход − расход = остаток на конец». Завершите оценкой запаса в днях. Если преподаватель попросит показать все три запроса с оконными функциями, запустите **03, 06, 09**. Оценка дефицита использует наблюдаемый расход и не включает будущие поставки.

## Сравнение PostgreSQL и ClickHouse

Запускайте из этой папки. Команды с `-p warehouse-benchmark` работают в отдельном Compose-проекте. Учебный стенд продолжает использовать проект `warehouse-initial`.

```powershell
docker compose -p warehouse-benchmark up -d --wait postgres clickhouse
docker compose -p warehouse-benchmark build runner
docker compose -p warehouse-benchmark run --rm runner python generator-.py --seed 42 init --apply-ddl 01_oltp_schema_2.sql --years 2 --end-date 2026-10-31 --movements 600000
docker compose -p warehouse-benchmark run --rm runner python benchmark.py --warmup 2 --runs 10 | Tee-Object -FilePath .\benchmark-results.txt
```

Генерация запускается один раз. Скрипт копирует тот же снимок движений в ClickHouse и сверяет число строк и уникальных ID. В каждом замере он сравнивает все строки результата. Три задачи: дневной оборот по складам, топ-20 товаров по отгрузке склада № 1 за последние 90 дней истории и месячные поступления по поставщикам. Скрипт требует не менее 500 000 движений. Для пробного теста на меньшем объёме есть параметр `--min-rows`.

Замер включает отправку запроса и получение результата. Подготовка данных, сверка результатов и два прогревочных запуска исключены. Базы запускаются по очереди, а порядок чередуется. Кеш результатов ClickHouse отключён, кеши данных остаются прогретыми. В отчёте есть 10 отдельных замеров, медиана, p90 и отношение `pg_over_ch`. Значение больше 1 означает, что ClickHouse выполнил эту задачу быстрее. Если `match` не подтверждён, скрипт прерывает замер.

На защите покажите объём снимка, `match=yes` и три строки с медианами. Это сравнение операционной схемы PostgreSQL с таблицей фактов ClickHouse на одинаковых задачах. На результат влияют устройство таблиц, ключ сортировки, ресурсы Docker и стоимость получения ответа.

## Восстановление после частичного сбоя

На учебном стенде сначала запишите результат запроса ниже. Затем пересоберите runner, добавьте одну тестовую порцию и запустите ETL с флагом имитации сбоя.

```powershell
docker compose up -d --wait postgres clickhouse
docker compose build runner
docker compose run --rm runner python generator-.py --seed 42 increment --days 1 --no-updates
docker compose run --rm runner python initial_load.py --incremental --fail-before-publish
```

Перед первым запуском генератора, после имитации сбоя и после каждого повтора проверяйте опубликованную таблицу.

```powershell
docker compose exec clickhouse clickhouse-client --user warehouse --password warehouse_local --query "SELECT count() AS rows, uniqExact(movement_id) AS unique_ids, max(source_modified_at) AS watermark, sum(amount) AS amount FROM warehouse_dwh.fact_movement"
```

Первый запуск должен закончиться `TEST_FAILURE_BEFORE_PUBLISH`: staging и таблица-кандидат были созданы, но опубликованный факт ещё не заменён. Показатели опубликованного факта должны совпасть с исходными. Затем запустите ETL **без** тестового флага и **без** повторной генерации:

```powershell
docker compose run --rm runner python initial_load.py --incremental --verify
docker compose run --rm runner python initial_load.py --incremental --verify
```

Первый повтор загрузит ожидающие изменения и сверит принятые движения. Второй покажет `rows_loaded=0 inserted=0 updated=0`. В запросе к ClickHouse число строк должно совпасть с числом уникальных ID. Watermark выводится из опубликованного факта, поэтому при сбое до публикации остаётся исходным.


### Постоянный журнал запусков

ETL создаёт `warehouse_dwh.etl_run_log` при первом запуске. Один `batch_id` связывает запись журнала с пакетом ETL. На старте записывается `RUNNING`, при завершении — `SUCCESS` или `FAILED`. `rows_loaded` считает опубликованные версии. При тестовом сбое перед публикацией это поле равно нулю, хотя часть данных уже прочитана. `rows_rejected` относится к проверенным строкам текущего пакета. Запрос с `FINAL` показывает последний статус каждого пакета без ожидания слияния частей.

```powershell
docker compose exec clickhouse clickhouse-client --user warehouse --password warehouse_local --query "SELECT batch_id, mode, started_at, finished_at, status, rows_read, rows_loaded, rows_rejected, error_message FROM warehouse_dwh.etl_run_log FINAL ORDER BY started_at DESC LIMIT 3 FORMAT PrettyCompact"
```

После теста восстановления ожидаются `FAILED`, затем `SUCCESS` с применёнными строками и `SUCCESS` с нулевой загрузкой. При принудительном завершении процесса или потере связи с ClickHouse последняя сохранённая запись может остаться в статусе `RUNNING`.
