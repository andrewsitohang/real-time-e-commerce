import argparse
from datetime import date
import json
import math
import time
import uuid

import psycopg
from history import history
from simulator import simulate


def log(event, **fields):
    print(json.dumps({"event": event, **fields}), flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    subs = parser.add_subparsers(dest="action", required=True)
    for cmd in ("load","replay","simulate","audit"):
        sub = subs.add_parser(cmd)
        if cmd == "simulate":
            sub.add_argument("--run", required=True)
            sub.add_argument("--count", type=int, default=10)
        else:
            sub.add_argument("--batch", type=uuid.UUID, required=True)
            sub.add_argument("--cutoff", type=date.fromisoformat, default=date(2018,9,1))
        sub.add_argument("--rate", type=float, default=2)
    args = parser.parse_args()
    if not math.isfinite(args.rate) or args.rate <= 0 or getattr(args,"count",1) < 1:
        parser.error("rate and count must be positive")
    for attempt in range(5):
        try:
            db = psycopg.connect(autocommit=True, connect_timeout=5)
            break
        except psycopg.OperationalError:
            if attempt == 4:
                raise
            time.sleep(2**attempt)
    with db:
        if args.action == "simulate":
            simulate(db,args,log)
        else:
            history(db,args,log)
