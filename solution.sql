
CREATE EXTENSION IF NOT EXISTS pg_cron;

-- 1. Створити партиціоновану таблицю Т1 з полями "дата", "айді", "сума", "стан", "гуід операції",
-- "повідомлення" (жсонб) яке включає номер рахунку, айді клієнта, тип операції - онлайн чи офлайн
--
-- Вибрав партиціонування по даті - місячні партиції

CREATE TABLE t1 (
    operation_timestamp              timestamptz     NOT NULL,
    id              bigint          GENERATED ALWAYS AS IDENTITY,
    amount          numeric(18,2)   NOT NULL CHECK (amount >= 0),
    status          smallint        NOT NULL DEFAULT 0 CHECK (status IN (0, 1)),
    operation_guid  uuid            NOT NULL DEFAULT gen_random_uuid(),
    message         jsonb           NOT NULL,
    CONSTRAINT pk_t1 PRIMARY KEY (operation_timestamp, id)
) PARTITION BY RANGE (operation_timestamp);

CREATE TABLE t1_2025_12 PARTITION OF t1 FOR VALUES FROM ('2025-12-01') TO ('2026-01-01');
CREATE TABLE t1_2026_01 PARTITION OF t1 FOR VALUES FROM ('2026-01-01') TO ('2026-02-01');
CREATE TABLE t1_2026_02 PARTITION OF t1 FOR VALUES FROM ('2026-02-01') TO ('2026-03-01');
CREATE TABLE t1_2026_03 PARTITION OF t1 FOR VALUES FROM ('2026-03-01') TO ('2026-04-01');

-- для інсертів поза діапазоном
CREATE TABLE t1_default PARTITION OF t1 DEFAULT;

-- Частковий індекс для завдання 5 — тільки необроблені записи
CREATE INDEX idx_t1_pending_by_id ON t1 (id) WHERE status = 0;

-- Унікальність guid в межах партиції. Для глобальної в 3 таску
CREATE UNIQUE INDEX idx_t1_operation_guid_timestamp ON t1 (operation_guid, operation_timestamp);

-- 3. Забезпечити унікальність даних по полю гуід операції
--
-- Зробив згідно ТЗ, але на проді я б швидше всього так не робив,
-- думаю було б достатньо UNIQUE(guid, operation_timestamp) і нормальної
-- генерації гуід на стороні .net. Але ТЗ
-- просить забезпечити унікальність тому реєстр.

CREATE TABLE t1_guid_registry (
    operation_guid uuid PRIMARY KEY
);

CREATE OR REPLACE FUNCTION fn_check_guid_unique()
RETURNS trigger
LANGUAGE plpgsql
AS $$
BEGIN
    INSERT INTO t1_guid_registry (operation_guid)
    VALUES (NEW.operation_guid);

    RETURN NEW;
EXCEPTION
    WHEN unique_violation THEN
        RAISE EXCEPTION 'Дублікат operation_guid: %', NEW.operation_guid;
END;
$$;

CREATE TRIGGER trg_t1_check_guid
BEFORE INSERT ON t1
FOR EACH ROW
EXECUTE FUNCTION fn_check_guid_unique();

-- 2. Генерація даних

CREATE OR REPLACE PROCEDURE sp_generate_data(
    p_row_count  integer DEFAULT 120000,
    p_start_date date    DEFAULT DATE '2025-12-01',
    p_end_date   date    DEFAULT DATE '2026-03-31'
)
LANGUAGE plpgsql
AS $$
DECLARE
    v_days integer;
BEGIN
    IF p_end_date < p_start_date THEN
        RAISE EXCEPTION 'p_end_date має бути >= p_start_date';
    END IF;

    v_days := p_end_date - p_start_date;

    ALTER TABLE t1 DISABLE TRIGGER trg_t1_check_guid;

    INSERT INTO t1 (operation_timestamp, amount, status, operation_guid, message)
    SELECT
        (p_start_date + (random() * v_days)::int)::timestamptz
            + (random() * 86399) * interval '1 second',
        round((random() * 9999.99 + 0.01)::numeric, 2),
        CASE WHEN random() < 0.8 THEN 1 ELSE 0 END,
        gen_random_uuid(),
        jsonb_build_object(
            'account_number', 'ACC-' || lpad(((random() * 99999)::int)::text, 5, '0'),
            'client_id',      (random() * 999 + 1)::int,
            'operation_type', CASE WHEN random() < 0.5 THEN 'online' ELSE 'offline' END
        )
    FROM generate_series(1, p_row_count);

    -- Масово заповнюємо реєстр (замість 120к тригерних вставок)
    INSERT INTO t1_guid_registry (operation_guid)
    SELECT operation_guid
    FROM t1
    ON CONFLICT (operation_guid) DO NOTHING;

    ALTER TABLE t1 ENABLE TRIGGER trg_t1_check_guid;

    RAISE NOTICE 'Згенеровано % рядків', p_row_count;
END;
$$;

CALL sp_generate_data();




-- 4. Створити регламентне завдання, яке буде викликати функцію/процедуру
-- додавання запису в таблицю Т1 кожні 5 секунд із "стан"-ом операції = 0

CREATE OR REPLACE FUNCTION fn_generate_single_record()
RETURNS void
LANGUAGE plpgsql
AS $$
DECLARE
    v_types text[] := ARRAY['online', 'offline'];
BEGIN
    INSERT INTO t1 (operation_timestamp, amount, status, operation_guid, message)
    VALUES (
        clock_timestamp(),
        round((random() * 9999.99 + 0.01)::numeric, 2),
        0,
        gen_random_uuid(),
        jsonb_build_object(
            'account_number', 'ACC-' || lpad(((random() * 99999)::int)::text, 5, '0'),
            'client_id',      (random() * 999 + 1)::int,
            'operation_type', v_types[(floor(random() * 2) + 1)::int]
        )
    );
END;
$$;

SELECT cron.schedule(
    'task4_insert_every_5s',
    '5 seconds',
    'SELECT fn_generate_single_record()'
);

-- 6. Створити механізм зберігання поточної загальної суми поля "сума"
-- по "айді клієнта" та "типу" операції в матеріалізованому представленні
-- з оновленням при кожному оновленні поля "стан" таблиці Т1 з 0 на 1

CREATE MATERIALIZED VIEW mv_client_totals AS
SELECT
    (message ->> 'client_id')::int AS client_id,
    message ->> 'operation_type'   AS operation_type,
    SUM(amount)                    AS total_amount,
    COUNT(*)                       AS operation_count
FROM t1
WHERE status = 1
GROUP BY
    (message ->> 'client_id')::int,
    message ->> 'operation_type'
WITH DATA;

CREATE UNIQUE INDEX idx_mv_client_totals_pk
    ON mv_client_totals (client_id, operation_type);

CREATE OR REPLACE FUNCTION fn_refresh_mv_client_totals()
RETURNS void
LANGUAGE plpgsql
AS $$
BEGIN
    REFRESH MATERIALIZED VIEW CONCURRENTLY mv_client_totals;
END;
$$;

-- 5. Створити регламентне завдання, яке кожні три секунди буде оновлювати поле "стан" таблиці Т1 з 0 на 1 для парних та непарних "айді"
-- (тобто якщо кількість секунд парна - оновлюються з 0 на 1 парні айді, інакше - непарні)

CREATE OR REPLACE PROCEDURE sp_update_pending_status()
LANGUAGE plpgsql
AS $$
DECLARE
    v_parity        integer;
    v_rows_updated  integer;
BEGIN
    v_parity := EXTRACT(SECOND FROM clock_timestamp())::int % 2;

    WITH to_update AS (
        SELECT operation_timestamp, id
        FROM t1
        WHERE status = 0
          AND id % 2 = v_parity
        ORDER BY operation_timestamp, id
        LIMIT 100
        FOR UPDATE SKIP LOCKED
    )
    UPDATE t1
    SET status = 1
    FROM to_update
    WHERE t1.operation_timestamp = to_update.operation_timestamp
      AND t1.id = to_update.id;

    GET DIAGNOSTICS v_rows_updated = ROW_COUNT;

    IF v_rows_updated > 0 THEN
        PERFORM fn_refresh_mv_client_totals();
    END IF;
END;
$$;

SELECT cron.schedule(
    'task5_update_status_every_3s',
    '3 seconds',
    'CALL sp_update_pending_status()'
);

-- 7. Налаштувати реплікацію створеної таблиці Т1 на інший інстанс
--
-- publish_via_partition_root = true
--
-- Перед цим потрібно:
--   ALTER SYSTEM SET wal_level = 'logical';
--   Створити юзера з REPLICATION і дати SELECT на t1 + партиції
--   Додати хост саба в pg_hba.conf

CREATE PUBLICATION pub_t1
FOR TABLE t1
WITH (publish_via_partition_root = true);

-- На іншому інстансі:
-- 1. Створити таку ж структуру t1 + партиції
--
-- 2. Підписатись
--
-- CREATE SUBSCRIPTION sub_t1
-- CONNECTION 'host=localhost port=5460 dbname=mydb user=replicator password=1'
-- PUBLICATION pub_t1
-- WITH (
--     copy_data = true,
--     create_slot = true,
--     synchronous_commit = off
-- );



-- тест квері

SELECT tableoid::regclass AS partition_name, count(*)
FROM t1 GROUP BY 1 ORDER BY 1;

SELECT count(*) AS pending_count
FROM t1 WHERE status = 0;

SELECT * FROM mv_client_totals
ORDER BY total_amount DESC LIMIT 10;

SELECT jobid, jobname, schedule, command, active
FROM cron.job ORDER BY jobid;
