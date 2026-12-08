import os
import time
import pymssql
from contract import SOURCE, TARGET, KEYS, convert


def stage_connection():
    return pymssql.connect(server=os.environ["STAGE_HOST"], user="sa",
                           password=os.environ["STAGE_PASSWORD"], database="olist_stage",
                           autocommit=True, login_timeout=10, charset="UTF-8")


def prepare(pg, stage, batch):
    """Copy a single completed batch into session-local typed work tables."""
    cur = stage.cursor()
    cur.execute("SELECT status FROM stg.batches WHERE batch_id=%s", (batch,))
    if cur.fetchone() != ("ready",):
        raise ValueError("SSIS batch must be ready")
    for name, source in SOURCE.items():
        dest = "payments" if name == "order_payments" else name
        columns = TARGET[name].split()
        fields = ",".join(columns)
        pg.execute(f"CREATE TEMP TABLE raw AS SELECT {fields} FROM ops.{dest} WITH NO DATA")
        cur.execute(f"SELECT row_id,{','.join(source)} FROM stg.{name} WHERE batch_id=%s", (batch,))
        count = 0
        with pg.cursor().copy(f"COPY raw ({fields}) FROM STDIN") as copy:
            for row in cur:
                try:
                    copy.write_row(tuple(convert(f, v) for f, v in zip(columns, row[1:], strict=True)))
                except ValueError as exc:
                    detail = f"row_id={row[0]}: {exc}"
                    with stage_connection() as errors:
                        errors.cursor().execute("INSERT INTO stg.rejects(batch_id,filename,detail) VALUES (%s,%s,%s)",
                                                (batch, f"olist_{name}_dataset.csv", detail))
                    raise ValueError(f"{name} {detail}") from exc
                count += 1
        if not count:
            raise ValueError(f"empty source: {name}")
        pg.execute(f"CREATE TEMP TABLE src_{name} AS SELECT DISTINCT * FROM raw")
        # Conflicting duplicate keys fail the batch before any business writes.
        pg.execute(f"CREATE UNIQUE INDEX ON src_{name} ({KEYS[name]})")
        pg.execute("DROP TABLE raw")
        pg.execute(f"ANALYZE src_{name}")
    for name in ("order_items","order_payments"):
        if pg.execute(f"SELECT 1 FROM src_{name} x LEFT JOIN src_orders o USING(order_id) WHERE o.order_id IS NULL LIMIT 1").fetchone():
            raise ValueError(f"orphan order in {name}")


def apply_rows(pg, name, predicate="", args=()):
    dest = "payments" if name == "order_payments" else name
    fields = ",".join(TARGET[name].split())
    extra_fields, extra_values = ",origin", ",'olist'"
    if dest == "payments":
        extra_fields += ",status"
        extra_values += ",'recorded'"
    # Compare existing business values so an ID collision cannot silently hide source changes.
    keys = KEYS[name]
    mismatch = " OR ".join(f"d.{f} IS DISTINCT FROM s.{f}" for f in TARGET[name].split())
    source = f"(SELECT * FROM src_{name} {predicate})"
    if pg.execute(f"SELECT 1 FROM {source} s JOIN ops.{dest} d USING ({keys}) "
                  f"WHERE d.origin <> 'olist' OR {mismatch} LIMIT 1", args).fetchone():
        raise ValueError(f"existing {dest} key has different source values")
    return pg.execute(f"INSERT INTO ops.{dest} ({fields}{extra_fields}) SELECT {fields}{extra_values} "
                      f"FROM src_{name} {predicate} ON CONFLICT ({keys}) DO NOTHING", args).rowcount


def history(pg, args, log):
    batch = str(args.batch)
    with stage_connection() as stage, pg.transaction():
        prepare(pg, stage, batch)
    # The split uses source-local calendar dates, independent of the host timezone.
    cutoff = args.cutoff
    before = "purchased_at < (%s::date::timestamp AT TIME ZONE 'America/Sao_Paulo')"
    if args.action == "audit":
        sizes = {}
        for name in SOURCE:
            dest = "payments" if name == "order_payments" else name
            fields = ",".join(TARGET[name].split())
            missing = pg.execute(f"SELECT 1 FROM (SELECT {fields} FROM src_{name} EXCEPT "
                                 f"SELECT {fields} FROM ops.{dest} WHERE origin='olist') diff LIMIT 1").fetchone()
            if missing:
                raise ValueError(f"staging row missing or changed in ops.{dest}")
            sizes[name] = pg.execute(f"SELECT count(*) FROM src_{name}").fetchone()[0]
        baseline, replay = pg.execute(f"SELECT count(*) FILTER (WHERE {before}),count(*) FILTER (WHERE NOT ({before})) FROM src_orders",
                                      (cutoff,cutoff)).fetchone()
        if not baseline or not replay:
            raise ValueError("choose a cutoff with orders on both sides")
        log("stage_reconciled", batch=batch, counts=sizes, baseline=baseline, replay=replay)
        return
    with pg.transaction():
        pg.execute("SELECT pg_advisory_xact_lock(703001)")
        for name in ("customers","sellers","products"):
            apply_rows(pg, name)
        if args.action == "load":
            counts = {}
            for name in ("orders","order_items","order_payments"):
                counts[name] = apply_rows(pg,name,f"WHERE order_id IN (SELECT order_id FROM src_orders WHERE {before})",(cutoff,))
    if args.action == "load":
        log("baseline_committed", batch=batch, inserted=counts)
        return
    ids = pg.execute(f"SELECT order_id FROM src_orders WHERE NOT ({before}) ORDER BY purchased_at,order_id", (cutoff,)).fetchall()
    inserted = 0
    for (order_id,) in ids:
        with pg.transaction():
            pg.execute("SELECT pg_advisory_xact_lock(703001)")
            changed = [apply_rows(pg, name, "WHERE order_id=%s", (order_id,))
                       for name in ("orders","order_items","order_payments")]
        if any(changed):
            inserted += changed[0]
            time.sleep(1 / args.rate)
    log("replay_committed", batch=batch, inserted_orders=inserted, selected_orders=len(ids))
