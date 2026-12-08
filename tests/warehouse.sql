DO $test$
BEGIN
    IF current_database() <> 'warehouse' OR
       (SELECT count(*) FROM pg_namespace WHERE nspname IN ('landing','staging','intermediate','marts')) <> 4 OR
       NOT EXISTS (SELECT FROM public.schema_migrations WHERE name='001_foundation.sql') THEN
        RAISE EXCEPTION 'Warehouse foundation missing';
    END IF;
END
$test$;
