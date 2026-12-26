"""TxScope local read-only research interface. Python standard library only."""
from __future__ import annotations
import argparse
import hashlib
import json
import math
import mimetypes
import sqlite3
import sys
import threading
import webbrowser
from collections import deque
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlparse, parse_qs

STATIC = Path(__file__).resolve().parent / "static"
DAYS = ("2016-07-08", "2016-07-09")
STRATEGIES = ("frozen", "expanding", "rolling15", "delayed3", "rule", "hybrid")
POLICIES = STRATEGIES[:4]
LABELS = ("illicit", "licit", "unknown")
KINDS = ("peer", "fee", "mining", "self", "all")
BUDGETS = (10, 25, 50, 100, 200)
PERIODS = ("validation", "early_test", "late_test", "test")


class ApiError(Exception):
    def __init__(self, message, status=400):
        super().__init__(message)
        self.status = status


def getint(q, key, default=None, lo=0, hi=2**63-1):
    raw = q.get(key, default)
    try:
        if raw is None or isinstance(raw, bool):
            raise ValueError()
        val = int(raw)
    except (ValueError, TypeError, OverflowError):
        raise ApiError(f"Поле {key}: требуется целое число.")
    if not lo <= val <= hi:
        raise ApiError(f"Поле {key}: допустимо от {lo} до {hi}.")
    return val


def choice(q, key, choices, default):
    value = q.get(key, default)
    if value not in choices:
        raise ApiError(f"Недопустимое значение {key}.")
    return value


def rows(c, query, args=()):
    return [dict(r) for r in c.execute(query, args)]


def row(c, query, args=()):
    r = c.execute(query, args).fetchone()
    return dict(r) if r is not None else None


def required(r, message):
    if r is None:
        raise ApiError(message, 404)
    return r


def load_manifest(db):
    mf = db.parent / "manifest.json"
    if not mf.is_file():
        raise ValueError("Рядом с базой должен быть manifest.json из законченного этапа 08.")
    m = json.loads(mf.read_text(encoding="utf-8-sig"))
    if not (m.get("completed") is True and m.get("stage") == "08_application_data"
            and m.get("schema_version") == "1.0"
            and m.get("checks_total", 0) > 0 and m.get("checks_passed") == m.get("checks_total")
            and m.get("database") == db.name and m.get("database_bytes") == db.stat().st_size
            and m.get("files", {}).get(db.name, {}).get("bytes") == db.stat().st_size):
        raise ValueError("Manifest не соответствует завершённой SQLite-базе этапа 08.")
    return m


def discover():
    # Project folder may contain txscope/ alongside notebooks/ and outputs/.
    roots = dict.fromkeys([Path.cwd(), *Path.cwd().parents, *Path(__file__).resolve().parents])
    candidates = []
    for root in roots:
        for db in (root / "outputs" / "08_application_data").glob("*/txscope.sqlite"):
            try:
                m = load_manifest(db)
                candidates.append((m.get("created_utc", ""), db.resolve()))
            except (OSError, ValueError, TypeError):
                continue
    if not candidates:
        raise FileNotFoundError("Не найдена готовая база. Помести папку txscope рядом с outputs/ и запусти этап 08 или укажи --db путь.")
    return max(candidates)[1]


class Store:
    def __init__(self, db, verify=False):
        self.db = Path(db).resolve()
        self.manifest = load_manifest(self.db)
        self.verified_hash = False
        if verify:
            h = hashlib.sha256()
            with self.db.open("rb") as f:
                for chunk in iter(lambda: f.read(1024 * 1024), b""):
                    h.update(chunk)
            expected = self.manifest["files"][self.db.name]["sha256"]
            if h.hexdigest() != expected:
                raise ValueError("SHA-256 базы не совпадает с manifest.")
            self.verified_hash = True
        with self.connect() as c:
            self.meta = {r["key"]: r["value"] for r in rows(c, "SELECT key,value FROM app_metadata")}
            if self.meta.get("schema_version") != "1.0" or self.meta.get("candidate") != self.manifest.get("candidate"):
                raise ValueError("Несовместимая схема или кандидат модели.")
            names = {r[0] for r in c.execute("SELECT name FROM sqlite_master")}
            needed = {"e_transaction_card", "e_edges", "e_rankings", "e_features", "e_feature_catalog",
                      "e_queue_budget", "e_model_metrics", "e_policy_metrics", "e_policy_steps", "e_score_drift",
                      "e_frozen_reproduction", "o_nodes", "o_edges", "o_entities", "o_pair_comparison",
                      "o_snapshot_summary", "o_flow_categories", "app_contract"}
            if needed - names:
                raise ValueError("В базе отсутствуют таблицы: " + ", ".join(sorted(needed - names)))
            if verify and c.execute("PRAGMA quick_check").fetchall()[0][0] != "ok":
                raise ValueError("SQLite quick_check не пройден.")
        self.cached_overview = None
        self.cache_lock = threading.Lock()

    @contextmanager
    def connect(self):
        c = sqlite3.connect(self.db.as_uri() + "?mode=ro", uri=True, timeout=10)
        c.row_factory = sqlite3.Row
        c.execute("PRAGMA query_only=ON")
        c.execute("PRAGMA foreign_keys=ON")
        try:
            yield c
        finally:
            c.close()

    def info(self):
        return {"metadata": self.meta, "run": self.manifest["run_folder"],
                "candidate": self.manifest["candidate"], "threshold": self.manifest["historical_threshold"],
                "checks": [self.manifest["checks_passed"], self.manifest["checks_total"]],
                "database_bytes": self.manifest["database_bytes"], "hash_verified": self.verified_hash,
                "schema_version": self.manifest["schema_version"]}

    def overview(self, c):
        with self.cache_lock:
            if self.cached_overview is not None:
                return self.cached_overview
            temporal = rows(c, """SELECT t.time_step, COUNT(*) total,
                     SUM(t.source_label='illicit') illicit, SUM(t.source_label='licit') licit,
                     SUM(t.source_label='unknown') unknown,
                     SUM(s.txId IS NOT NULL) scored, SUM(r.txId IS NOT NULL) ranked
                     FROM e_transactions t LEFT JOIN e_scores s USING(txId)
                     LEFT JOIN e_rankings r USING(txId) GROUP BY t.time_step ORDER BY t.time_step""")
            self.cached_overview = {
                "steps": temporal,
                "elliptic": {"transactions": sum(r["total"] for r in temporal),
                             "edges": c.execute("SELECT COUNT(*) FROM e_edges").fetchone()[0],
                             "features": c.execute("SELECT COUNT(*) FROM e_feature_catalog").fetchone()[0],
                             "scored": sum(r["scored"] for r in temporal),
                             "ranked": sum(r["ranked"] for r in temporal)},
                "snapshots": rows(c, "SELECT * FROM o_snapshot_summary ORDER BY day"),
                "categories": rows(c, "SELECT * FROM o_flow_categories ORDER BY day,kind"),
                "overlap": rows(c, "SELECT * FROM o_overlap_summary"),
                "candidate_metrics": rows(c, "SELECT * FROM e_frozen_reproduction"),
                "contract": rows(c, "SELECT * FROM app_contract"),
            }
            return self.cached_overview

    def e_list(self, c, q):
        step = getint(q, "step", 43, 1, 49)
        label = choice(q, "label", ("all", *LABELS), "all")
        order = choice(q, "sort", ("id", "degree", "score"), "id")
        limit = getint(q, "limit", 30, 1, 100)
        offset = getint(q, "offset", 0, 0, 200000)
        where = "t.time_step=?"
        args = [step]
        if label != "all":
            where += " AND t.source_label=?"
            args.append(label)
        sort_sql = {"id": "t.txId", "degree": "g.total_degree DESC,t.txId",
                    "score": "s.frozen_score IS NULL,s.frozen_score DESC,t.txId"}[order]
        total = c.execute("SELECT COUNT(*) FROM e_transactions t WHERE " + where, args).fetchone()[0]
        results = rows(c, f"""SELECT t.txId,t.time_step,t.source_label,g.in_degree,g.out_degree,
                   s.frozen_score FROM e_transactions t JOIN e_graph g USING(txId)
                   LEFT JOIN e_scores s USING(txId) WHERE {where}
                   ORDER BY {sort_sql} LIMIT ? OFFSET ?""", (*args, limit, offset))
        return {"rows": results, "total": total, "step": step, "offset": offset, "limit": limit}

    def e_card(self, c, q):
        ident = getint(q, "id")
        card = required(row(c, "SELECT * FROM e_transaction_card WHERE txId=?", (ident,)),
                        "Транзакция с таким ID отсутствует в Elliptic.")
        feature = required(row(c, "SELECT * FROM e_features WHERE txId=?", (ident,)), "Нет вектора признаков.")
        catalog = rows(c, "SELECT * FROM e_feature_catalog ORDER BY source_feature_id")
        return {"card": card, "graph": row(c, "SELECT * FROM e_graph WHERE txId=?", (ident,)),
                "flags": row(c, "SELECT * FROM e_flags WHERE txId=?", (ident,)),
                "rankings": row(c, "SELECT * FROM e_rankings WHERE txId=?", (ident,)),
                "features": [dict(m, value=feature.get(m["feature"])) for m in catalog],
                "flag_thresholds": rows(c, "SELECT * FROM e_flag_thresholds WHERE time_step=? AND q=0.99", (card["time_step"],))}

    def o_list(self, c, q):
        day = choice(q, "day", DAYS, DAYS[0])
        sort = choice(q, "sort", ("out", "in", "id"), "out")
        limit = getint(q, "limit", 30, 1, 100)
        offset = getint(q, "offset", 0, 0, 500000)
        where = "day=?"
        total = c.execute("SELECT COUNT(*) FROM o_entities WHERE day=?", (day,)).fetchone()[0]
        order = {"out": "out_satoshi DESC,entity_id", "in": "in_satoshi DESC,entity_id", "id": "entity_id"}[sort]
        return {"rows": rows(c, f"""SELECT entity_id,day,in_degree,out_degree,in_satoshi,out_satoshi,
                 in_btc,out_btc,observed_net_btc FROM o_entities WHERE {where}
                 ORDER BY {order} LIMIT ? OFFSET ?""", (day, limit, offset)), "total": total,
                 "limit": limit, "offset": offset, "day": day}

    def o_card(self, c, q):
        day = choice(q, "day", DAYS, DAYS[0])
        ident = getint(q, "id")
        node = required(row(c, "SELECT * FROM o_nodes WHERE day=? AND entity_id=?", (day, ident)),
                        "Сущность отсутствует в выбранном дневном срезе ORBITAAL.")
        entity = row(c, "SELECT * FROM o_entities WHERE day=? AND entity_id=?", (day, ident))
        flows = rows(c, """SELECT kind,'out' direction,COUNT(*) pairs,SUM(satoshi) satoshi FROM o_edges
                            WHERE day=? AND src_id=? GROUP BY kind UNION ALL
                            SELECT kind,'in' direction,COUNT(*) pairs,SUM(satoshi) satoshi FROM o_edges
                            WHERE day=? AND dst_id=? GROUP BY kind""", (day, ident, day, ident))
        return {"node": node, "entity": entity, "flows": flows,
                "flags": rows(c, "SELECT * FROM o_entity_flags WHERE day=? AND entity_id=?", (day, ident)),
                "other_days": rows(c, """SELECT n.day,n.entity_id,n.is_service,e.in_btc,e.out_btc,e.in_degree,e.out_degree
                         FROM o_nodes n LEFT JOIN o_entities e USING(day,entity_id)
                         WHERE n.entity_id=? ORDER BY n.day""", (ident,))}

    def graph(self, c, q, dataset):
        root = getint(q, "id")
        depth = getint(q, "depth", 1, 1, 2)
        per = getint(q, "limit", 8, 1, 30)
        direction = choice(q, "direction", ("both", "in", "out"), "both")
        day = choice(q, "day", DAYS, DAYS[0]) if dataset == "orbitaal" else None
        scope = choice(q, "scope", KINDS, "peer") if day else None
        if dataset == "elliptic":
            rootrow = required(row(c, "SELECT txId,time_step,source_label FROM e_transactions WHERE txId=?", (root,)), "Транзакция не найдена.")
        else:
            rootrow = required(row(c, "SELECT * FROM o_nodes WHERE day=? AND entity_id=?", (day, root)), "Сущность не найдена.")
        dirs = ("in", "out") if direction == "both" else (direction,)
        node_depth = {root: 0}
        node_side = {root: "center"}
        pending = deque([(root, 0)])
        found = {}
        capped = False
        max_nodes, max_edges = 120, 240
        coverage = {}
        expanded = set()
        def get_edges(n, d, full=False):
            field = "dst_id" if d == "in" else "src_id"
            if dataset == "elliptic":
                where, args = f"{field}=?", (n,)
                if full:
                    return row(c, f"SELECT COUNT(*) total,NULL satoshi FROM e_edges WHERE {where}", args)
                return rows(c, f"""SELECT src_id,dst_id FROM e_edges WHERE {where}
                                ORDER BY src_id,dst_id LIMIT ?""", (*args, per))
            where = f"day=? AND {field}=?" + (" AND kind=?" if scope != "all" else "")
            args = (day, n, scope) if scope != "all" else (day, n)
            if full:
                return row(c, f"SELECT COUNT(*) total,COALESCE(SUM(satoshi),0) satoshi FROM o_edges WHERE {where}", args)
            return rows(c, f"""SELECT src_id,dst_id,kind,satoshi,large_pair_p99 FROM o_edges WHERE {where}
                            ORDER BY satoshi DESC,src_id,dst_id LIMIT ?""", (*args, per))
        for d in dirs:
            coverage[d] = get_edges(root, d, True)
        while pending:
            n, hops = pending.popleft()
            if hops >= depth or n in expanded:
                continue
            expanded.add(n)
            for d in dirs:
                edges = get_edges(n, d)
                for e in edges:
                    src, dst = e["src_id"], e["dst_id"]
                    other = src if d == "in" else dst
                    k = (src, dst)
                    if k in found:
                        continue
                    if len(found) >= max_edges or (other not in node_depth and len(node_depth) >= max_nodes):
                        capped = True
                        continue
                    found[k] = e
                    if other not in node_depth:
                        node_depth[other] = hops + 1
                        node_side[other] = d if hops == 0 else node_side[n]
                        pending.append((other, hops + 1))
        ids = list(node_depth)
        marks = ",".join("?" for _ in ids)
        if dataset == "elliptic":
            data = rows(c, f"""SELECT t.txId id,t.source_label,t.time_step,g.in_degree,g.out_degree
                      FROM e_transactions t JOIN e_graph g USING(txId) WHERE t.txId IN ({marks})""", ids)
        else:
            data = rows(c, f"""SELECT n.entity_id id,n.is_service,e.in_degree,e.out_degree
                  FROM o_nodes n LEFT JOIN o_entities e USING(day,entity_id)
                  WHERE day=? AND n.entity_id IN ({marks})""", (day, *ids))
        nodes = [dict(n, depth=node_depth[n["id"]], side=node_side[n["id"]]) for n in data]
        for d, cov in coverage.items():
            shown = [e for e in found.values() if e["dst_id" if d == "in" else "src_id"] == root]
            cov["shown"] = len(shown)
            cov["shown_satoshi"] = sum(e["satoshi"] for e in shown) if day else None
        return {"dataset": dataset, "root": root, "day": day, "scope": scope, "nodes": nodes,
                "edges": list(found.values()), "coverage": coverage, "capped": capped,
                "depth": depth, "per_node_direction": per, "direction": direction,
                "max_nodes": max_nodes, "max_edges": max_edges}

    def o_pairs(self, c, q):
        day = choice(q, "day", DAYS, DAYS[0])
        filt = choice(q, "filter", ("all", "large"), "all")
        condition = "day=? AND kind='peer'" + (" AND large_pair_p99=1" if filt == "large" else "")
        limit = getint(q, "limit", 30, 1, 100)
        return {"rows": rows(c, f"""SELECT day,src_id,dst_id,satoshi,usd,large_pair_p99 FROM o_edges
                 WHERE {condition} ORDER BY satoshi DESC,src_id,dst_id LIMIT ?""", (day, limit)),
                 "thresholds": rows(c, """SELECT * FROM o_thresholds WHERE day=? AND population='directed_pair'
                    AND metric='btc' ORDER BY q""", (day,))}
    def o_pair(self, c, q):
        src = getint(q, "src")
        dst = getint(q, "dst")
        result = required(row(c, "SELECT * FROM o_pair_comparison WHERE src_id=? AND dst_id=?", (src, dst)),
                          "Такая направленная peer-пара не обнаружена в двух срезах.")
        return result

    def analytics(self, c, q):
        period = choice(q, "period", PERIODS, "validation")
        return {"models": rows(c, "SELECT * FROM e_model_metrics WHERE period=? ORDER BY algorithm,feature_set", (period,)),
                "candidate_metrics": rows(c, "SELECT * FROM e_frozen_reproduction"),
                "policies": rows(c, "SELECT * FROM e_policy_metrics ORDER BY test_start,policy"),
                "policy_steps": rows(c, "SELECT * FROM e_policy_steps ORDER BY time_step,policy"),
                "drift": rows(c, "SELECT * FROM e_score_drift ORDER BY time_step"),
                "period": period}

    def queue(self, c, q):
        step = getint(q, "step", 43, 40, 49)
        st = choice(q, "strategy", STRATEGIES, "frozen")
        k = getint(q, "k", 50, 10, 200)
        if k not in BUDGETS:
            raise ApiError("Выберите бюджет 10, 25, 50, 100 или 200.")
        # Column identifiers are from the hard-coded allowlist only.
        rank = "rank_" + st
        result = rows(c, f"""SELECT r.txId,r.time_step,r.{rank} rank,r.{st} score,
                     t.source_label,r.rank_model_pct,r.rank_rule_pct,f.local_005,
                     s.frozen_score,r.alert_frozen
                     FROM e_rankings r JOIN e_transactions t USING(txId)
                     JOIN e_features f USING(txId) LEFT JOIN e_scores s USING(txId)
                     WHERE r.time_step=? AND r.{rank}<=? ORDER BY r.{rank}""", (step, k))
        return {"rows": result, "step": step, "strategy": st, "k": k,
                "summary": rows(c, """SELECT * FROM e_queue_budget WHERE time_step=? AND requested_k=?
                                      ORDER BY pool,strategy""", (step, k)),
                "period_summary": rows(c, """SELECT * FROM e_queue_period WHERE budget_per_step=? AND pool='full'
                                      ORDER BY period,strategy""", (k,))}

    def api(self, path, q):
        if path == "/api/info":
            return self.info()
        with self.connect() as c:
            if path == "/api/overview": return self.overview(c)
            if path == "/api/elliptic/list": return self.e_list(c, q)
            if path == "/api/elliptic/card": return self.e_card(c, q)
            if path == "/api/elliptic/graph": return self.graph(c, q, "elliptic")
            if path == "/api/orbitaal/list": return self.o_list(c, q)
            if path == "/api/orbitaal/card": return self.o_card(c, q)
            if path == "/api/orbitaal/graph": return self.graph(c, q, "orbitaal")
            if path == "/api/orbitaal/pairs": return self.o_pairs(c, q)
            if path == "/api/orbitaal/pair": return self.o_pair(c, q)
            if path == "/api/analytics": return self.analytics(c, q)
            if path == "/api/queue": return self.queue(c, q)
            raise ApiError("Запрос не найден.", 404)


def clean_json(obj):
    if isinstance(obj, float) and not math.isfinite(obj): return None
    if isinstance(obj, dict): return {k: clean_json(v) for k, v in obj.items()}
    if isinstance(obj, (tuple, list)): return [clean_json(v) for v in obj]
    return obj


def handler_factory(store):
    class Handler(BaseHTTPRequestHandler):
        def send_data(self, code, body, ctype):
            self.send_response(code)
            self.send_header("Content-Type", ctype)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.send_header("X-Content-Type-Options", "nosniff")
            self.send_header("Content-Security-Policy", "default-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' data:; connect-src 'self'; frame-ancestors 'none'; base-uri 'none'")
            self.send_header("Referrer-Policy", "no-referrer")
            self.end_headers()
            self.wfile.write(body)
        def json(self, code, data):
            self.send_data(code, json.dumps(clean_json(data), ensure_ascii=False, allow_nan=False).encode(), "application/json; charset=utf-8")
        def do_GET(self):
            p = urlparse(self.path)
            # Static route allowlist prevents arbitrary access to local files.
            files = {"/": "index.html", "/index.html": "index.html", "/styles.css": "styles.css",
                     "/app.js": "app.js", "/graph.js": "graph.js", "/favicon.ico": "favicon.ico"}
            if p.path in files:
                f = STATIC / files[p.path]
                if not f.is_file(): self.send_data(404, b"Not found", "text/plain"); return
                mime = mimetypes.guess_type(f.name)[0] or "application/octet-stream"
                self.send_data(200, f.read_bytes(), mime + ("; charset=utf-8" if f.suffix != ".ico" else ""))
                return
            if not p.path.startswith("/api/"):
                self.json(404, {"error": "Страница не найдена."}); return
            try:
                q = {k: v[-1] for k, v in parse_qs(p.query, keep_blank_values=True, max_num_fields=24).items()}
                self.json(200, store.api(p.path, q))
            except ApiError as ex:
                self.json(ex.status, {"error": str(ex)})
            except (ValueError, sqlite3.Error) as ex:
                print(f"Query error: {ex}", file=sys.stderr)
                self.json(500, {"error": "Запрос к локальной базе не выполнен. Проверьте консоль."})
        def log_message(self, fmt, *args):
            print("%s - %s" % (self.address_string(), fmt % args))
    return Handler


def main():
    parser = argparse.ArgumentParser(description="TxScope :  локальное исследовательское приложение")
    parser.add_argument("--db", type=Path, help="Путь к txscope.sqlite из этапа 08")
    parser.add_argument("--port", type=int, default=8765)
    parser.add_argument("--no-browser", action="store_true")
    parser.add_argument("--verify", action="store_true", help="Пересчитать SHA-256 базы и проверить SQLite перед запуском")
    args = parser.parse_args()
    try:
        db = args.db or discover()
        store = Store(db, args.verify)
        http = ThreadingHTTPServer(("127.0.0.1", args.port), handler_factory(store))
        url = f"http://127.0.0.1:{http.server_port}"
        print(f"TxScope открыт: {url}\nИсточник: {db}\nКандидат: {store.meta['candidate']} | Режим: только чтение\nCtrl+C :  остановить сервер.", flush=True)
        if not args.no_browser:
            threading.Timer(.5, lambda: webbrowser.open(url)).start()
        try:
            http.serve_forever()
        except KeyboardInterrupt:
            print("\nTxScope остановлен.")
        finally:
            http.server_close()
    except (OSError, ValueError, sqlite3.Error) as ex:
        print("Не удалось запустить TxScope:", ex, file=sys.stderr)
        sys.exit(1)


if __name__ == "__main__":
    main()
