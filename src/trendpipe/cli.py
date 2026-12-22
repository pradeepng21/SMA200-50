"""Command line entry point: ``trendpipe <group> <command>``.

Exit codes (stable, so cron and orchestrators can act on them):
    0  success
    1  the command failed
    2  bad usage or configuration
    3  the database is unreachable (usually safe to retry)
"""

from __future__ import annotations

import argparse
import logging
import sys
from collections.abc import Callable
from datetime import date, datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import psycopg

from trendpipe import migrate as migrations
from trendpipe.config import AppConfig, ConfigError, Settings, load_config, load_settings
from trendpipe.db import connect
from trendpipe.engine.runner import RunMismatch
from trendpipe.etl.pipeline import IngestionLocked, IssueNotAcceptable
from trendpipe.logging_setup import configure_logging
from trendpipe.universe import UniverseError, load_snapshot, read_snapshot

EXIT_OK, EXIT_FAILED, EXIT_CONFIG, EXIT_DB_UNAVAILABLE = 0, 1, 2, 3

log = logging.getLogger("trendpipe")


def cmd_db_migrate(settings: Settings, _config: AppConfig, _args: argparse.Namespace) -> int:
    with connect(settings.database_url) as conn:
        applied = migrations.migrate(conn)
    log.info("schema up to date", extra={"applied": [m.filename for m in applied]})
    return EXIT_OK


def cmd_db_status(settings: Settings, _config: AppConfig, _args: argparse.Namespace) -> int:
    with connect(settings.database_url) as conn:
        rows = migrations.status(conn)
        ts = conn.execute("SELECT extversion FROM pg_extension WHERE extname = 'timescaledb'").fetchone()
    print(f"timescaledb: {ts[0] if ts else 'not installed'}")
    for r in rows:
        when = r.applied_at.isoformat(timespec="seconds") if r.applied_at else ""
        print(f"{r.version:04d}  {r.state:8s} {r.name:28s} {when}")
    return EXIT_OK if all(r.applied_at for r in rows) else EXIT_FAILED


def cmd_universe_load(settings: Settings, config: AppConfig, args: argparse.Namespace) -> int:
    path = Path(args.file) if args.file else config.universe.snapshot_file
    snapshot = read_snapshot(
        path, index_code=config.universe.index_code, expected_members=config.universe.expected_members
    )
    with connect(settings.database_url) as conn:
        result = load_snapshot(conn, snapshot, config.universe.benchmarks)
    print(
        f"{snapshot.index_code} as of {snapshot.as_of_date}: {len(snapshot.members)} members, "
        f"snapshot {'created' if result.snapshot_created else 'already loaded'}, "
        f"{result.instruments_inserted} instruments inserted, {result.instruments_updated} updated"
    )
    return EXIT_OK


def cmd_calendar_load(settings: Settings, config: AppConfig, _args: argparse.Namespace) -> int:
    from trendpipe.etl.calendar import ensure_calendar

    today = datetime.now(ZoneInfo(config.ingestion.timezone)).date()
    with connect(settings.database_url) as conn:
        changed = ensure_calendar(conn, config.data.start_date, today, config.ingestion.special_sessions_file)
    print(f"NSE calendar through {today.year}-12-31: {changed} rows inserted or changed")
    return EXIT_OK


def cmd_init(settings: Settings, config: AppConfig, args: argparse.Namespace) -> int:
    """Migrate, load the universe and the calendar. Safe to run on every container start."""
    cmd_db_migrate(settings, config, args)
    args.file = None
    cmd_universe_load(settings, config, args)
    return cmd_calendar_load(settings, config, args)


def cmd_ingest(settings: Settings, config: AppConfig, args: argparse.Namespace) -> int:
    from trendpipe.etl.pipeline import ingest
    from trendpipe.etl.sources import YFinanceSource

    source = YFinanceSource(timezone=config.ingestion.timezone)
    with connect(settings.database_url) as conn:
        s = ingest(conn, config, source, symbols=_symbols(args), end=args.end)
    print(f"run {s.run_id} ({s.mode}) {s.status} through {s.eval_end}: {s.requested} instruments, "
          f"{s.up_to_date} already current, {s.succeeded} loaded, {len(s.failed)} failed")
    print(f"rows fetched {s.rows_fetched}, inserted {s.rows_inserted}, quarantined {s.rows_quarantined}")
    for (check, severity), n in sorted(s.issues.items()):
        print(f"  {check:20s} {severity:5s} {n}")
    for symbol, error in sorted(s.failed.items()):
        print(f"  FAILED {symbol}: {error}")
    return EXIT_OK if s.status == "succeeded" else EXIT_FAILED


def cmd_dq_report(settings: Settings, _config: AppConfig, args: argparse.Namespace) -> int:
    with connect(settings.database_url) as conn:
        totals = conn.execute(
            "SELECT check_name, severity, quarantined, count(*), count(DISTINCT symbol) FROM v_dq_open "
            "GROUP BY 1, 2, 3 ORDER BY 3 DESC, 1").fetchall()
        recent = conn.execute(
            "SELECT dq_issue_id, symbol, trade_date, check_name, severity, message FROM v_dq_open "
            "ORDER BY quarantined DESC, trade_date DESC LIMIT %s", (args.limit,)).fetchall()
    if not totals:
        print("no open data-quality issues")
        return EXIT_OK
    print(f"{'check':20s} {'severity':8s} {'quarantined':11s} {'issues':>6s} {'symbols':>7s}")
    for check, severity, quarantined, n, n_sym in totals:
        print(f"{check:20s} {severity:8s} {'yes' if quarantined else 'no':11s} {n:6d} {n_sym:7d}")
    print(f"\nmost relevant {len(recent)}:")
    for issue_id, symbol, d, check, severity, message in recent:
        print(f"  #{issue_id:<6d} {symbol:12s} {d} {check:18s} {severity:5s} {message}")
    return EXIT_OK


def cmd_dq_recheck(settings: Settings, config: AppConfig, args: argparse.Namespace) -> int:
    from trendpipe.etl.pipeline import recheck

    with connect(settings.database_url) as conn:
        s = recheck(conn, config, config.data.vendor, symbols=_symbols(args))
    print(f"run {s.run_id}: rechecked {s.succeeded} instruments")
    for (check, severity), n in sorted(s.issues.items()):
        print(f"  {check:20s} {severity:5s} {n}")
    return EXIT_OK


def cmd_dq_accept(settings: Settings, config: AppConfig, args: argparse.Namespace) -> int:
    from trendpipe.etl.pipeline import accept_issue

    with connect(settings.database_url) as conn:
        s = accept_issue(conn, config, args.issue_id, args.note)
    print(f"issue {args.issue_id} accepted; clean layer rebuilt (run {s.run_id})")
    return EXIT_OK


def cmd_backtest(settings: Settings, config: AppConfig, args: argparse.Namespace) -> int:
    from trendpipe.engine.metrics import format_table
    from trendpipe.engine.runner import backtest

    with connect(settings.database_url) as conn:
        r = backtest(conn, config, until=args.until)
    m = r.metrics
    print(f"run {r.run_id}  {r.start} .. {r.end}  config {config.strategy.config_hash()[:12]}")
    print("rows written: " + ", ".join(f"{k} {v:,}" for k, v in r.rows.items()))
    print("seconds: " + ", ".join(f"{k} {v:.2f}" for k, v in r.timings.items()))
    if m:
        print(f"\nmeasured from {m['measured_from']} (first position); "
              f"avg exposure {m['avg_exposure']:.0%}, avg names {m['avg_names']:.1f}")
        print(format_table({"strategy (gross)": m["strategy_gross"], "strategy (net of costs)": m["strategy_net"],
                            f"buy & hold {config.universe.benchmark}": m["buy_and_hold"]}))
    return EXIT_OK


def cmd_advance(settings: Settings, config: AppConfig, args: argparse.Namespace) -> int:
    from trendpipe.engine.runner import advance

    with connect(settings.database_url) as conn:
        days = advance(conn, config, args.run, through=args.through)
    print(f"run {args.run}: advanced {len(days)} session(s)" + (f" through {days[-1]}" if days else ""))
    return EXIT_OK


def cmd_bench(settings: Settings, config: AppConfig, args: argparse.Namespace) -> int:
    from trendpipe.engine.bench import real_loader, run_bench, synthetic_panel

    p = config.strategy
    cases = []
    with connect(settings.database_url) as conn:
        if not args.synthetic_only:
            cases.append(("real universe", run_bench(p, real_loader(conn, config), conn)))
        for n in args.symbols:
            panel = synthetic_panel(n, args.days, seed=0)
            cases.append((f"synthetic {n}", run_bench(p, lambda panel=panel: panel, conn)))
    phases = ["load", "features", "signals", "persist", "total"]
    print(f"{'dataset':16s} {'shape':48s}" + "".join(f"{ph:>10s}" for ph in phases) + f"{'peak MB':>10s}")
    for name, b in cases:
        cells = "".join(f"{b.seconds.get(ph, float('nan')):>9.2f}s" for ph in phases)
        print(f"{name:16s} {b.shape:48s}{cells}{b.peak_mb:>10.0f}")
    print("\npersisted rows per run: " + "; ".join(
        f"{name}: " + ", ".join(f"{k} {v:,}" for k, v in b.output_rows.items()) for name, b in cases))
    return EXIT_OK


def _topics(config: AppConfig) -> dict[str, int]:
    return {config.stream.bars_topic: config.stream.partitions, config.stream.orders_topic: 1}


def cmd_replay(settings: Settings, config: AppConfig, args: argparse.Namespace) -> int:
    from dataclasses import replace as dc_replace

    from trendpipe.stream.replay import Chaos, load_sessions, replay
    from trendpipe.stream.transport import KafkaSink, ensure_topics

    s = config.stream
    ensure_topics(settings.kafka_bootstrap_servers, _topics(config), recreate=(s.bars_topic,) if args.reset else ())
    with connect(settings.database_url) as conn:
        sessions = load_sessions(conn, config, args.start, args.end)
    if not sessions:
        raise LookupError(f"no clean bars between {args.start} and {args.end}")
    chaos = Chaos.demo() if args.chaos else Chaos()
    if args.late:
        chaos = dc_replace(chaos, late=args.late)
    speed = s.replay_speed if args.speed is None else args.speed
    sink = KafkaSink(settings.kafka_bootstrap_servers)
    st = replay(sink, sessions, topic=s.bars_topic, partitions=s.partitions, speed=speed, chaos=chaos)
    print(f"replayed {st.sessions} sessions ({sessions[0][0]} .. {sessions[-1][0]}) to {s.bars_topic}: "
          f"{st.bars} bars, {st.duplicates} duplicates, {st.early} early, {st.late} late, {st.malformed} malformed")
    return EXIT_OK


def cmd_consume(settings: Settings, config: AppConfig, args: argparse.Namespace) -> int:
    from trendpipe.stream.consumer import LiveConsumer
    from trendpipe.stream.transport import KafkaLog, KafkaSink, ensure_topics

    s = config.stream
    ensure_topics(settings.kafka_bootstrap_servers, _topics(config))
    source = KafkaLog(settings.kafka_bootstrap_servers, s.bars_topic, s.consumer_group)
    try:
        with connect(settings.database_url) as conn:
            consumer = LiveConsumer(conn, config, source, KafkaSink(settings.kafka_bootstrap_servers))
            consumer.install_signal_handlers()
            st = consumer.run_forever(idle_exit_seconds=args.exit_when_idle)
    finally:
        source.close()
    print(f"consumed {st.consumed} messages, applied {len(st.sessions)} sessions, published {st.published}; "
          f"events {st.events}")
    return EXIT_OK


def cmd_live_status(settings: Settings, config: AppConfig, _args: argparse.Namespace) -> int:
    with connect(settings.database_url) as conn:
        run = conn.execute(
            "SELECT r.run_id, r.live_start, r.end_date, h.lag, h.messages_consumed, h.updated_at, "
            "(SELECT count(*) FROM stream_session s WHERE s.run_id = r.run_id), "
            "(SELECT count(*) FROM order_intent o WHERE o.run_id = r.run_id), "
            "(SELECT count(*) FROM order_intent o WHERE o.run_id = r.run_id AND o.status = 'rejected'), "
            "(SELECT count(*) FROM outbox x WHERE x.run_id = r.run_id AND x.published_at IS NULL), "
            "(SELECT nav_net FROM portfolio_daily p WHERE p.run_id = r.run_id ORDER BY trade_date DESC LIMIT 1) "
            "FROM strategy_run r LEFT JOIN consumer_heartbeat h ON h.consumer_group = r.consumer_group "
            "WHERE r.run_type = 'live_sim' AND r.status = 'running' AND r.consumer_group = %s",
            (config.stream.consumer_group,)).fetchone()
        if run is None:
            print(f"no running live run for consumer group {config.stream.consumer_group} "
                  "(the first replayed session creates one; seeding it takes about 20 s)")
            return EXIT_OK
        events = conn.execute("SELECT event_type, count(*) FROM stream_event WHERE run_id = %s GROUP BY 1 ORDER BY 1",
                              (run[0],)).fetchall()
    run_id, live_start, end, lag, consumed, beat, sessions, orders, rejected, pending, nav = run
    print(f"live run {run_id}: live since {live_start}, last session applied {end}, NAV (net) {nav:.4f}")
    print(f"sessions {sessions}, orders {orders} ({rejected} rejected), outbox pending {pending}")
    print(f"consumer: lag {lag}, messages {consumed}, heartbeat {beat}")
    print("stream events: " + (", ".join(f"{k} {v}" for k, v in events) or "none"))
    return EXIT_OK


def cmd_live_stop(settings: Settings, config: AppConfig, _args: argparse.Namespace) -> int:
    with connect(settings.database_url) as conn:
        cur = conn.execute(
            "UPDATE strategy_run SET status = 'succeeded', finished_at = now() WHERE run_type = 'live_sim' "
            "AND status = 'running' AND consumer_group = %s RETURNING run_id", (config.stream.consumer_group,))
        row = cur.fetchone()
    print(f"stopped live run {row[0]}; restart the consumer to begin a new one" if row else "no running live run")
    return EXIT_OK


def cmd_serve(settings: Settings, config: AppConfig, args: argparse.Namespace) -> int:
    import uvicorn

    from trendpipe.api.app import create_app

    # log_config=None leaves logging to our JSON root handler; requests are logged by the app.
    uvicorn.run(create_app(settings, config), host=args.host, port=args.port, log_config=None, access_log=False)
    return EXIT_OK


def cmd_topics_reset(settings: Settings, config: AppConfig, _args: argparse.Namespace) -> int:
    from trendpipe.stream.transport import ensure_topics

    topics = _topics(config)
    ensure_topics(settings.kafka_bootstrap_servers, topics, recreate=tuple(topics))
    print(f"recreated {', '.join(topics)}")
    return EXIT_OK


def cmd_compare(settings: Settings, _config: AppConfig, args: argparse.Namespace) -> int:
    from trendpipe.compare import compare_runs

    with connect(settings.database_url) as conn:
        diffs = compare_runs(conn, args.run_a, args.run_b, args.since)
    for d in diffs:
        print(f"{d.table:16s} rows {d.rows_a:>8,} vs {d.rows_b:>8,}   differing {d.differing}")
    return EXIT_OK if all(d.differing == 0 and d.rows_a == d.rows_b for d in diffs) else EXIT_FAILED


def _symbols(args: argparse.Namespace) -> list[str] | None:
    return [s.strip() for s in args.symbols.split(",") if s.strip()] if args.symbols else None


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="trendpipe", description=__doc__.splitlines()[0])
    groups = parser.add_subparsers(dest="group", required=True)

    init = groups.add_parser("init", help="migrate the schema, load the universe and calendar (idempotent)")
    init.set_defaults(func=cmd_init)

    ing = groups.add_parser("ingest", help="fetch missing daily bars, run DQ, rebuild the clean layer")
    ing.add_argument("--symbols", help="comma-separated NSE symbols (default: universe + benchmarks)")
    ing.add_argument("--end", type=date.fromisoformat,
                     help="last session to load, YYYY-MM-DD (default: last final session)")
    ing.set_defaults(func=cmd_ingest)

    bt = groups.add_parser("backtest", help="run the strategy over the whole history (batch) and store it")
    bt.add_argument("--until", type=date.fromisoformat, help="use data up to this date, YYYY-MM-DD")
    bt.set_defaults(func=cmd_backtest)

    adv = groups.add_parser("advance", help="extend a run one session at a time (incremental)")
    adv.add_argument("--run", required=True, help="strategy run id")
    adv.add_argument("--through", type=date.fromisoformat, help="stop after this date")
    adv.set_defaults(func=cmd_advance)

    bn = groups.add_parser("bench", help="runtime and peak memory: real universe and synthetic ones")
    bn.add_argument("--symbols", type=int, nargs="+", default=[500], help="synthetic universe sizes")
    bn.add_argument("--days", type=int, default=2520, help="synthetic sessions (2520 = 10 years)")
    bn.add_argument("--synthetic-only", action="store_true")
    bn.set_defaults(func=cmd_bench)

    rp = groups.add_parser("replay", help="publish stored bars to Kafka, session by session")
    rp.add_argument("--from", dest="start", type=date.fromisoformat, required=True)
    rp.add_argument("--to", dest="end", type=date.fromisoformat, required=True)
    rp.add_argument("--speed", type=float, help="sessions per second (0 = as fast as possible)")
    rp.add_argument("--chaos", action="store_true", help="duplicates, shuffled and early bars, garbage messages")
    rp.add_argument("--late", type=int, default=0, help="hold back this many bars until the next session")
    rp.add_argument("--reset", action="store_true", help="delete and recreate the bars topic first")
    rp.set_defaults(func=cmd_replay)

    co = groups.add_parser("consume", help="run the strategy consumer (until stopped)")
    co.add_argument("--exit-when-idle", type=float, help="stop after this many seconds without messages")
    co.set_defaults(func=cmd_consume)

    lv = groups.add_parser("live", help="the live simulation run").add_subparsers(dest="command", required=True)
    lv.add_parser("status", help="progress, lag, orders and stream events").set_defaults(func=cmd_live_status)
    lv.add_parser("stop", help="close the running live run; the next consumer start begins a new one") \
        .set_defaults(func=cmd_live_stop)

    sv = groups.add_parser("serve", help="run the HTTP API")
    sv.add_argument("--host", default="127.0.0.1")
    sv.add_argument("--port", type=int, default=8000)
    sv.set_defaults(func=cmd_serve)

    tp = groups.add_parser("topics", help="Kafka topics").add_subparsers(dest="command", required=True)
    tp.add_parser("reset", help="delete and recreate the bars and orders topics (stop the consumer first)") \
        .set_defaults(func=cmd_topics_reset)

    cmp_ = groups.add_parser("compare", help="compare two runs' stored outputs row by row; exit 1 if they differ")
    cmp_.add_argument("run_a")
    cmp_.add_argument("run_b")
    cmp_.add_argument("--since", type=date.fromisoformat)
    cmp_.set_defaults(func=cmd_compare)

    cal = groups.add_parser("calendar", help="NSE trading calendar").add_subparsers(dest="command", required=True)
    cal.add_parser("load", help="load or refresh the calendar").set_defaults(func=cmd_calendar_load)

    dqp = groups.add_parser("dq", help="data quality").add_subparsers(dest="command", required=True)
    rep = dqp.add_parser("report", help="summarise open issues")
    rep.add_argument("--limit", type=int, default=25)
    rep.set_defaults(func=cmd_dq_report)
    rc = dqp.add_parser("recheck", help="re-run all series checks on stored history (no fetching)")
    rc.add_argument("--symbols", help="comma-separated NSE symbols")
    rc.set_defaults(func=cmd_dq_recheck)
    acc = dqp.add_parser("accept", help="accept a quarantined row as genuine and rebuild its instrument")
    acc.add_argument("issue_id", type=int)
    acc.add_argument("--note", required=True, help="why the data is genuine")
    acc.set_defaults(func=cmd_dq_accept)

    db = groups.add_parser("db", help="schema management").add_subparsers(dest="command", required=True)
    db.add_parser("migrate", help="apply pending migrations").set_defaults(func=cmd_db_migrate)
    db.add_parser("status", help="list migrations; exit 1 if any are pending").set_defaults(func=cmd_db_status)

    uni = groups.add_parser("universe", help="index constituents").add_subparsers(dest="command", required=True)
    load = uni.add_parser("load", help="load a constituent snapshot (default: the one in the config)")
    load.add_argument("--file", help="path to an NSE constituent CSV with a .meta.json beside it")
    load.set_defaults(func=cmd_universe_load)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    command: Callable[[Settings, AppConfig, argparse.Namespace], int] = args.func
    try:
        settings = load_settings()
        configure_logging(settings.log_level)
        config = load_config(settings.trendpipe_config)
        return command(settings, config, args)
    except ConfigError as exc:
        configure_logging()
        log.error("configuration error", extra={"error": str(exc)})
        return EXIT_CONFIG
    except psycopg.OperationalError as exc:
        # No SQLSTATE means the server was never reached. Server-side operational
        # errors such as lock timeouts carry one, and count as ordinary failures.
        if exc.sqlstate is None:
            log.error("database unavailable", extra={"error": str(exc).strip()})
            return EXIT_DB_UNAVAILABLE
        log.exception("database error")
        return EXIT_FAILED
    except LookupError as exc:
        log.error("bad request", extra={"error": str(exc)})
        return EXIT_CONFIG
    except (migrations.MigrationError, UniverseError, IngestionLocked, IssueNotAcceptable, RunMismatch) as exc:
        log.error("command failed", extra={"error": str(exc)})
        return EXIT_FAILED
    except Exception:
        log.exception("unexpected error")
        return EXIT_FAILED


if __name__ == "__main__":
    sys.exit(main())
