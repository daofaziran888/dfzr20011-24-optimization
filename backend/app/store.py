"""Durable module records; a write transaction holds its snapshot through validation.
Cross-module associations for patrol, sampling, pollution, and rectification workflows."""
from __future__ import annotations

from contextlib import closing, contextmanager
from contextvars import ContextVar
import json
import os
from pathlib import Path
import sqlite3
import threading

from app.seed import SEED_ROWS


class Store:
    def __init__(self, db_path: str | None = None):
        if db_path:
            self.path = Path(db_path)
        else:
            self.path = Path(os.environ.get("WORKBENCH_DB", "runtime/workbench.sqlite3"))
        if not str(self.path).startswith(":memory:"):
            self.path.parent.mkdir(parents=True, exist_ok=True)
        self.active = ContextVar("workbench_transaction", default=None)
        # 影像续传按凭据（ticket）串行化，避免后台自动回传与前台重传并发写同一张图
        self._transfer_locks: dict[str, threading.Lock] = {}
        self._transfer_locks_guard = threading.Lock()
        with closing(self.connect()) as db, db:
            db.execute(
                "CREATE TABLE IF NOT EXISTS modules (name TEXT PRIMARY KEY, records TEXT NOT NULL)"
            )
            db.execute(
                "CREATE TABLE IF NOT EXISTS cross_refs (source_module TEXT, source_id INTEGER, "
                "target_module TEXT, target_id INTEGER, ref_type TEXT, PRIMARY KEY (source_module, source_id, target_module, target_id, ref_type))"
            )
            db.execute(
                "CREATE TABLE IF NOT EXISTS photo_transfers ("
                "ticket TEXT PRIMARY KEY, "
                "content_hash TEXT NOT NULL, "
                "file_name TEXT NOT NULL, "
                "file_size INTEGER NOT NULL, "
                "chunk_size INTEGER NOT NULL, "
                "total_chunks INTEGER NOT NULL, "
                "received_chunks TEXT NOT NULL, "
                "blob BLOB, "
                "state TEXT NOT NULL, "
                "photo_id INTEGER, "
                "meta TEXT NOT NULL, "
                "client_id TEXT, "
                "created_at TEXT NOT NULL, "
                "updated_at TEXT NOT NULL)"
            )
            db.execute(
                "CREATE INDEX IF NOT EXISTS idx_photo_transfers_hash ON photo_transfers(content_hash)"
            )
            db.executemany(
                "INSERT OR IGNORE INTO modules VALUES (?,?)",
                [
                    (name, json.dumps(rows, ensure_ascii=False))
                    for name, rows in SEED_ROWS.items()
                ],
            )

    def connect(self):
        db_path = str(self.path)
        if db_path == ":memory:":
            db_path = "file::memory:?cache=shared"
        conn = sqlite3.connect(db_path, timeout=30, uri=db_path.startswith("file:"))
        conn.execute("PRAGMA journal_mode=WAL")
        return conn

    @contextmanager
    def edit(self, module):
        with closing(self.connect()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            records = self.read(db, module)
            token = self.active.set((db, module, records))
            try:
                yield db
                db.execute(
                    "UPDATE modules SET records=? WHERE name=?",
                    (json.dumps(records, ensure_ascii=False), module),
                )
            finally:
                self.active.reset(token)

    def _active_db(self):
        """获取当前事务的 db 连接，若无事务则自动创建。"""
        active = self.active.get()
        if active:
            return active[0]
        return None

    @staticmethod
    def read(db, module):
        row = db.execute(
            "SELECT records FROM modules WHERE name=?", (module,)
        ).fetchone()
        return json.loads(row[0]) if row else []

    def module_names(self):
        return sorted(SEED_ROWS)

    def rows(self, module):
        active = self.active.get()
        if active:
            db, current, records = active
            return records if module == current else self.read(db, module)
        with closing(self.connect()) as db:
            return self.read(db, module)

    def find(self, module, entry_id):
        return next((row for row in self.rows(module) if row["id"] == entry_id), None)

    # ── Cross-module association methods ──

    def link_ref(self, source_module, source_id, target_module, target_id, ref_type):
        """Create a cross-module reference."""
        db = self._active_db()
        if db:
            db.execute(
                "INSERT OR IGNORE INTO cross_refs VALUES (?,?,?,?,?)",
                (source_module, source_id, target_module, target_id, ref_type),
            )
        else:
            with closing(self.connect()) as conn:
                conn.execute(
                    "INSERT OR IGNORE INTO cross_refs VALUES (?,?,?,?,?)",
                    (source_module, source_id, target_module, target_id, ref_type),
                )
                conn.commit()

    def get_refs_from(self, source_module, source_id, ref_type=None):
        """Get targets referenced from a source entry."""
        db = self._active_db()
        if db:
            if ref_type:
                return [
                    {"target_module": r[0], "target_id": r[1], "ref_type": r[2]}
                    for r in db.execute(
                        "SELECT target_module, target_id, ref_type FROM cross_refs WHERE source_module=? AND source_id=? AND ref_type=?",
                        (source_module, source_id, ref_type),
                    ).fetchall()
                ]
            else:
                return [
                    {"target_module": r[0], "target_id": r[1], "ref_type": r[2]}
                    for r in db.execute(
                        "SELECT target_module, target_id, ref_type FROM cross_refs WHERE source_module=? AND source_id=?",
                        (source_module, source_id),
                    ).fetchall()
                ]
        with closing(self.connect()) as conn:
            if ref_type:
                rows = conn.execute(
                    "SELECT target_module, target_id, ref_type FROM cross_refs WHERE source_module=? AND source_id=? AND ref_type=?",
                    (source_module, source_id, ref_type),
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT target_module, target_id, ref_type FROM cross_refs WHERE source_module=? AND source_id=?",
                    (source_module, source_id),
                ).fetchall()
        return [
            {"target_module": r[0], "target_id": r[1], "ref_type": r[2]} for r in rows
        ]

    def get_refs_to(self, target_module, target_id, ref_type=None):
        """Get sources that reference a target entry."""
        db = self._active_db()
        if db:
            if ref_type:
                return [
                    {"source_module": r[0], "source_id": r[1], "ref_type": r[2]}
                    for r in db.execute(
                        "SELECT source_module, source_id, ref_type FROM cross_refs WHERE target_module=? AND target_id=? AND ref_type=?",
                        (target_module, target_id, ref_type),
                    ).fetchall()
                ]
            else:
                return [
                    {"source_module": r[0], "source_id": r[1], "ref_type": r[2]}
                    for r in db.execute(
                        "SELECT source_module, source_id, ref_type FROM cross_refs WHERE target_module=? AND target_id=?",
                        (target_module, target_id),
                    ).fetchall()
                ]
        with closing(self.connect()) as conn:
            if ref_type:
                rows = conn.execute(
                    "SELECT source_module, source_id, ref_type FROM cross_refs WHERE target_module=? AND target_id=? AND ref_type=?",
                    (target_module, target_id, ref_type),
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT source_module, source_id, ref_type FROM cross_refs WHERE target_module=? AND target_id=?",
                    (target_module, target_id),
                ).fetchall()
        return [
            {"source_module": r[0], "source_id": r[1], "ref_type": r[2]} for r in rows
        ]

    def auto_generate_dispatch(self, patrol_route_id):
        """Automatically generate dispatch tasks from a patrol route plan."""
        route = self.find("patrol_route", patrol_route_id)
        if route is None:
            return None
        db = self._active_db()
        if db:
            # 在活跃事务中操作
            dispatch_rows = self.read(db, "dispatch")
            new_id = max((int(r.get("id", 0)) for r in dispatch_rows), default=0) + 1
            task = {
                "id": new_id,
                "status": "草稿",
                "pending": True,
                "abnormal": False,
                "任务内容": f"巡护任务：{route.get('路线名称', '')}",
                "指派人员": route.get("负责人", ""),
                "执行时段": route.get("巡护频次", ""),
                "完成状态": "待执行",
                "登记编号": f"DISP-{new_id:04d}",
                "负责人": route.get("负责人", ""),
                "生效版本": "v1.0",
                "备注说明": f"由巡护路线「{route.get('路线名称', '')}」自动生成",
            }
            dispatch_rows.append(task)
            db.execute(
                "UPDATE modules SET records=? WHERE name=?",
                (json.dumps(dispatch_rows, ensure_ascii=False), "dispatch"),
            )
            db.execute(
                "INSERT OR IGNORE INTO cross_refs VALUES (?,?,?,?,?)",
                ("patrol_route", patrol_route_id, "dispatch", new_id, "auto_generate"),
            )
            return task
        else:
            with closing(self.connect()) as conn, conn:
                conn.execute("BEGIN IMMEDIATE")
                dispatch_rows = self.read(conn, "dispatch")
                new_id = max((int(r.get("id", 0)) for r in dispatch_rows), default=0) + 1
                task = {
                    "id": new_id,
                    "status": "草稿",
                    "pending": True,
                    "abnormal": False,
                    "任务内容": f"巡护任务：{route.get('路线名称', '')}",
                    "指派人员": route.get("负责人", ""),
                    "执行时段": route.get("巡护频次", ""),
                    "完成状态": "待执行",
                    "登记编号": f"DISP-{new_id:04d}",
                    "负责人": route.get("负责人", ""),
                    "生效版本": "v1.0",
                    "备注说明": f"由巡护路线「{route.get('路线名称', '')}」自动生成",
                }
                dispatch_rows.append(task)
                conn.execute(
                    "UPDATE modules SET records=? WHERE name=?",
                    (json.dumps(dispatch_rows, ensure_ascii=False), "dispatch"),
                )
                conn.execute(
                    "INSERT OR IGNORE INTO cross_refs VALUES (?,?,?,?,?)",
                    ("patrol_route", patrol_route_id, "dispatch", new_id, "auto_generate"),
                )
                return task

    def create_rectify_from_pollution(self, pollution_id):
        """Create a rectification order linked to a pollution event."""
        event = self.find("pollution", pollution_id)
        if event is None:
            return None
        db = self._active_db()
        if db:
            rectify_rows = self.read(db, "rectify")
            new_id = max((int(r.get("id", 0)) for r in rectify_rows), default=0) + 1
            rectify = self._build_rectify(new_id, event, pollution_id)
            rectify_rows.append(rectify)
            db.execute(
                "UPDATE modules SET records=? WHERE name=?",
                (json.dumps(rectify_rows, ensure_ascii=False), "rectify"),
            )
            db.execute(
                "INSERT OR IGNORE INTO cross_refs VALUES (?,?,?,?,?)",
                ("pollution", pollution_id, "rectify", new_id, "auto_rectify"),
            )
            return rectify
        else:
            with closing(self.connect()) as conn, conn:
                conn.execute("BEGIN IMMEDIATE")
                rectify_rows = self.read(conn, "rectify")
                new_id = max((int(r.get("id", 0)) for r in rectify_rows), default=0) + 1
                rectify = self._build_rectify(new_id, event, pollution_id)
                rectify_rows.append(rectify)
                conn.execute(
                    "UPDATE modules SET records=? WHERE name=?",
                    (json.dumps(rectify_rows, ensure_ascii=False), "rectify"),
                )
                conn.execute(
                    "INSERT OR IGNORE INTO cross_refs VALUES (?,?,?,?,?)",
                    ("pollution", pollution_id, "rectify", new_id, "auto_rectify"),
                )
                return rectify

    @staticmethod
    def _build_rectify(new_id, event, pollution_id):
        return {
            "id": new_id,
            "status": "草稿",
            "pending": True,
            "abnormal": False,
            "整改事项": f"污染整治：{event.get('事件描述', '')[:20]}",
            "责任单位": event.get("负责人", ""),
            "整改期限": "2026-12-15",
            "验收结果": "待验收",
            "登记编号": f"RECT-{new_id:04d}",
            "负责人": event.get("负责人", ""),
            "生效版本": "v1.0",
            "备注说明": f"关联污染事件 POLL-{pollution_id:04d}",
        }

    def link_sample_to_route(self, sample_id, route_id):
        """Link a water sample record to a patrol route."""
        return self.link_ref("water_sample", sample_id, "patrol_route", route_id, "sampled_on")

    def link_species_to_route(self, species_id, route_id):
        """Link a species observation to a patrol route."""
        return self.link_ref("species", species_id, "patrol_route", route_id, "observed_on")

    def link_photo_to_sample(self, photo_id, sample_id):
        """Link a photo to a water sample record."""
        return self.link_ref("photo", photo_id, "water_sample", sample_id, "photo_of_sample")

    def link_photo_to_bankline(self, photo_id, bankline_id):
        """Link a photo to a bankline record."""
        return self.link_ref("photo", photo_id, "bankline", bankline_id, "photo_of_bankline")

    def link_marker_to_route(self, marker_id, route_id):
        """Link a marker as waypoint on a patrol route."""
        return self.link_ref("marker", marker_id, "patrol_route", route_id, "waypoint_on")

    def get_route_samples(self, route_id):
        """Get all water samples for a patrol route."""
        refs = self.get_refs_to("patrol_route", route_id, "sampled_on")
        return [self.find(r["source_module"], r["source_id"]) for r in refs if self.find(r["source_module"], r["source_id"])]

    def get_route_species(self, route_id):
        """Get all species observations for a patrol route."""
        refs = self.get_refs_to("patrol_route", route_id, "observed_on")
        return [self.find(r["source_module"], r["source_id"]) for r in refs if self.find(r["source_module"], r["source_id"])]

    def get_route_waypoints(self, route_id):
        """Get all markers as waypoints on a patrol route."""
        refs = self.get_refs_to("patrol_route", route_id, "waypoint_on")
        return [self.find(r["source_module"], r["source_id"]) for r in refs if self.find(r["source_module"], r["source_id"])]

    def get_pollution_rectifications(self, pollution_id):
        """Get rectification orders for a pollution event."""
        refs = self.get_refs_from("pollution", pollution_id, "auto_rectify")
        return [self.find(r["target_module"], r["target_id"]) for r in refs if self.find(r["target_module"], r["target_id"])]

    def get_sample_photos(self, sample_id):
        """Get photos linked to a water sample."""
        refs = self.get_refs_to("water_sample", sample_id, "photo_of_sample")
        return [self.find(r["source_module"], r["source_id"]) for r in refs if self.find(r["source_module"], r["source_id"])]

    def overview(self):
        with closing(self.connect()) as db:
            modules = []
            for key, encoded in db.execute(
                "SELECT name, records FROM modules ORDER BY name"
            ):
                rows = json.loads(encoded)
                modules.append(
                    dict(
                        name=key,
                        created=len(rows),
                        pending=sum(bool(r.get("pending")) for r in rows),
                        abnormal=sum(bool(r.get("abnormal")) for r in rows),
                    )
                )
        cards = [{"label": "业务模块", "value": len(modules)}]
        for field, label in [
            ("created", "记录总数"),
            ("pending", "待处理"),
            ("abnormal", "异常量"),
        ]:
            cards.append({"label": label, "value": sum(row[field] for row in modules)})
        return {"cards": cards, "modules": modules}

    # ── 影像续传（resumable photo transfer）持久化 ──

    def transfer_lock(self, ticket: str) -> threading.Lock:
        """同一张图（同一凭据）的所有分片写入共用一把锁，串行化并发回传。"""
        with self._transfer_locks_guard:
            lock = self._transfer_locks.get(ticket)
            if lock is None:
                lock = threading.Lock()
                self._transfer_locks[ticket] = lock
            return lock

    @staticmethod
    def _row_to_transfer(row: sqlite3.Row | tuple) -> dict[str, Any]:
        row = tuple(row)
        received = json.loads(row[6]) if row[6] else []
        meta = json.loads(row[10]) if row[10] else {}
        return {
            "ticket": row[0],
            "content_hash": row[1],
            "file_name": row[2],
            "file_size": row[3],
            "chunk_size": row[4],
            "total_chunks": row[5],
            "received_chunks": received,
            "blob": row[7],
            "state": row[8],
            "photo_id": row[9],
            "meta": meta,
            "client_id": row[11],
            "created_at": row[12],
            "updated_at": row[13],
        }

    TRANSFER_COLUMNS = (
        "ticket, content_hash, file_name, file_size, chunk_size, total_chunks, "
        "received_chunks, blob, state, photo_id, meta, client_id, created_at, updated_at"
    )

    def get_transfer(self, ticket: str) -> dict[str, Any] | None:
        with closing(self.connect()) as db:
            row = db.execute(
                f"SELECT {self.TRANSFER_COLUMNS} FROM photo_transfers WHERE ticket=?",
                (ticket,),
            ).fetchone()
        return self._row_to_transfer(row) if row else None

    def find_transfer_by_hash(self, content_hash: str) -> dict[str, Any] | None:
        """按内容哈希找已存在的续传会话：同内容重复回传复用同一份影像。"""
        with closing(self.connect()) as db:
            row = db.execute(
                f"SELECT {self.TRANSFER_COLUMNS} FROM photo_transfers "
                "WHERE content_hash=? ORDER BY rowid DESC LIMIT 1",
                (content_hash,),
            ).fetchone()
        return self._row_to_transfer(row) if row else None

    def insert_transfer(self, transfer: dict[str, Any]) -> None:
        with closing(self.connect()) as db, db:
            db.execute(
                "INSERT INTO photo_transfers (ticket, content_hash, file_name, file_size, "
                "chunk_size, total_chunks, received_chunks, blob, state, photo_id, meta, "
                "client_id, created_at, updated_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (
                    transfer["ticket"], transfer["content_hash"], transfer["file_name"],
                    transfer["file_size"], transfer["chunk_size"], transfer["total_chunks"],
                    json.dumps(transfer["received_chunks"]), transfer.get("blob"),
                    transfer["state"], transfer.get("photo_id"),
                    json.dumps(transfer.get("meta", {}), ensure_ascii=False),
                    transfer.get("client_id"), transfer["created_at"], transfer["updated_at"],
                ),
            )

    def save_transfer_chunk(self, ticket: str, received_chunks: list[int],
                            blob: bytes | None, updated_at: str) -> None:
        with closing(self.connect()) as db, db:
            db.execute(
                "UPDATE photo_transfers SET received_chunks=?, blob=?, updated_at=? WHERE ticket=?",
                (json.dumps(received_chunks), blob, updated_at, ticket),
            )

    def update_transfer_state(self, ticket: str, state: str, photo_id: int | None,
                              updated_at: str) -> None:
        with closing(self.connect()) as db, db:
            db.execute(
                "UPDATE photo_transfers SET state=?, photo_id=?, updated_at=? WHERE ticket=?",
                (state, photo_id, updated_at, ticket),
            )

    def list_transfers(self, client_id: str | None = None) -> list[dict[str, Any]]:
        with closing(self.connect()) as db:
            if client_id:
                rows = db.execute(
                    f"SELECT {self.TRANSFER_COLUMNS} FROM photo_transfers "
                    "WHERE client_id=? ORDER BY rowid",
                    (client_id,),
                ).fetchall()
            else:
                rows = db.execute(
                    f"SELECT {self.TRANSFER_COLUMNS} FROM photo_transfers ORDER BY rowid"
                ).fetchall()
        return [self._row_to_transfer(row) for row in rows]


store = Store()