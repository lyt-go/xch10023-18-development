"""离线交班包导入与签发离线交班受理单。

业务场景：
- 节点之间原本只有逐笔登记，缺少离线班组提交整份交接文件的入口。
- 本模块接收离线交班包，校验交出节点只对自己负责过的区段负责，随后签发
  离线交班受理单；接手节点据此续办进度。
- 旧节点恢复联网后迟到的包会与接手节点已确认的进度合并：已确认的进度必须
  保留，空缺区段（gap）与有争议的办结（dispute）会把可办区间截断，不会被
  连成一段直接跨过去。
- 同一文件重复导入是幂等的：可回查已收文件与节点，同一序号只接纳一次，但
  不同文件里相同序号会分别保留为各自的来源。

存储使用独立 SQLite 库（OFFLINE_HANDOVER_DB），与逐笔登记的模块库互不影响。
"""

from __future__ import annotations

from contextlib import contextmanager
from datetime import datetime, timezone
import os
from pathlib import Path
import sqlite3
from typing import Any, Iterable

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel, Field

router = APIRouter(prefix="/api/offline-handover", tags=["离线交班"])


# --------------------------------------------------------------------------- #
# 接口契约
# --------------------------------------------------------------------------- #
class ResponsibilityInput(BaseModel):
    """登记某节点负责过的区段，导入时只受理落在该区段内的序号。"""

    node: str = Field(min_length=1, max_length=100, pattern=r"\S")
    seq_from: int = Field(ge=0)
    seq_to: int = Field(ge=0)


class EntryInput(BaseModel):
    """离线文件里的一条逐笔结果。"""

    seq: int = Field(ge=0)
    result: str = Field(min_length=1, max_length=2000, pattern=r"\S")


class FileInput(BaseModel):
    """离线交班里的整份文件；同一文件编号重复导入只会回查、不会重复登记。"""

    file_code: str = Field(min_length=1, max_length=120, pattern=r"\S")
    handover_node: str = Field(min_length=1, max_length=100, pattern=r"\S")
    entries: list[EntryInput] = Field(min_length=1)


class PackageInput(BaseModel):
    """离线交班包：一次提交多份整份文件。"""

    package_code: str = Field(min_length=1, max_length=120, pattern=r"\S")
    receiver_node: str = Field(min_length=1, max_length=100, pattern=r"\S")
    files: list[FileInput] = Field(min_length=1)


class ConfirmInput(BaseModel):
    """接手节点对某序号结果的确认；已确认的进度必须保留，不允许被覆盖。"""

    seq: int = Field(ge=0)
    result: str = Field(min_length=1, max_length=2000, pattern=r"\S")
    node: str = Field(min_length=1, max_length=100, pattern=r"\S")
    source: str | None = Field(default=None, max_length=200)


# --------------------------------------------------------------------------- #
# 存储
# --------------------------------------------------------------------------- #
@contextmanager
def database():
    path = Path(os.environ.get("OFFLINE_HANDOVER_DB", "runtime/offline_handover.sqlite3"))
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(path, timeout=10)
    conn.row_factory = sqlite3.Row
    try:
        with conn:
            conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS responsibilities (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    node TEXT NOT NULL,
                    seq_from INTEGER NOT NULL,
                    seq_to INTEGER NOT NULL,
                    created_at TEXT NOT NULL,
                    UNIQUE(node, seq_from, seq_to)
                );
                CREATE TABLE IF NOT EXISTS packages (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    package_code TEXT NOT NULL UNIQUE,
                    receiver_node TEXT NOT NULL,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS files (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    file_code TEXT NOT NULL UNIQUE,
                    package_id INTEGER NOT NULL,
                    handover_node TEXT NOT NULL,
                    received_at TEXT NOT NULL,
                    FOREIGN KEY(package_id) REFERENCES packages(id)
                );
                CREATE TABLE IF NOT EXISTS entries (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    file_id INTEGER NOT NULL,
                    seq INTEGER NOT NULL,
                    result TEXT NOT NULL,
                    handover_node TEXT NOT NULL,
                    received_at TEXT NOT NULL,
                    UNIQUE(file_id, seq),
                    FOREIGN KEY(file_id) REFERENCES files(id)
                );
                CREATE TABLE IF NOT EXISTS confirmed (
                    seq INTEGER PRIMARY KEY,
                    result TEXT NOT NULL,
                    node TEXT NOT NULL,
                    source TEXT,
                    confirmed_at TEXT NOT NULL
                );
                """
            )
            conn.execute("BEGIN IMMEDIATE")
            yield conn
    finally:
        conn.close()


def now() -> str:
    return datetime.now(timezone.utc).isoformat()


# --------------------------------------------------------------------------- #
# 纯函数辅助：区间合并、来源汇总、争议判定
# --------------------------------------------------------------------------- #
def merge_ranges(ranges: Iterable[tuple[int, int]]) -> list[list[int]]:
    """把可能重叠/相邻的 [起, 止] 区段合并为互不相交的连续区段。"""
    points = sorted((int(a), int(b)) for a, b in ranges)
    merged: list[list[int]] = []
    for start, end in points:
        if not merged or start > merged[-1][1] + 1:
            merged.append([start, end])
        else:
            merged[-1][1] = max(merged[-1][1], end)
    return merged


def expand_ranges(ranges: Iterable[tuple[int, int]]) -> set[int]:
    out: set[int] = set()
    for start, end in ranges:
        out.update(range(int(start), int(end) + 1))
    return out


def responsibility_map(conn: sqlite3.Connection) -> dict[str, list[list[int]]]:
    raw: dict[str, list[tuple[int, int]]] = {}
    for row in conn.execute("SELECT node, seq_from, seq_to FROM responsibilities"):
        raw.setdefault(row["node"], []).append((row["seq_from"], row["seq_to"]))
    return {node: merge_ranges(pairs) for node, pairs in raw.items()}


def delivered_rows(conn: sqlite3.Connection) -> list[sqlite3.Row]:
    return conn.execute(
        "SELECT seq, result, handover_node, file_id FROM entries ORDER BY seq, id"
    ).fetchall()


def collect_sources(conn: sqlite3.Connection) -> dict[int, list[dict[str, Any]]]:
    """汇总每个序号的全部来源：离线导入条目 + 接手节点已确认结果。"""
    sources: dict[int, list[dict[str, Any]]] = {}
    for row in conn.execute(
        """
        SELECT e.seq, e.result, e.handover_node, f.file_code
        FROM entries e JOIN files f ON f.id = e.file_id
        ORDER BY e.seq, e.id
        """
    ):
        sources.setdefault(row["seq"], []).append(
            {
                "origin": "离线交班包",
                "result": row["result"],
                "node": row["handover_node"],
                "file_code": row["file_code"],
            }
        )
    for row in conn.execute("SELECT seq, result, node, source FROM confirmed ORDER BY seq"):
        sources.setdefault(row["seq"], []).append(
            {
                "origin": "接手确认",
                "result": row["result"],
                "node": row["node"],
                "file_code": row["source"],
            }
        )
    return sources


def disputed_seqs(sources: dict[int, list[dict[str, Any]]]) -> set[int]:
    """同一序号存在两种及以上不同结果时，该办结存在争议。"""
    return {
        seq
        for seq, items in sources.items()
        if len({item["result"] for item in items}) > 1
    }


def confirmed_map(conn: sqlite3.Connection) -> dict[int, dict[str, Any]]:
    return {
        row["seq"]: {
            "seq": row["seq"],
            "result": row["result"],
            "node": row["node"],
            "source": row["source"],
            "confirmed_at": row["confirmed_at"],
        }
        for row in conn.execute("SELECT * FROM confirmed")
    }


def handed_scope_for_package(
    conn: sqlite3.Connection,
    package_id: int,
    resp_map: dict[str, list[list[int]]],
) -> set[int]:
    """计算一个交班包实际划交的序号范围。

    对包内每个交出节点，取其在该包内实际交出序号的最小—最大跨度（含其中的
    空缺），再与该节点负责过的区段相交。从未随包交出的负责区段不计入。
    """
    scope: set[int] = set()
    handover_nodes = [
        row["handover_node"]
        for row in conn.execute(
            "SELECT DISTINCT handover_node FROM files WHERE package_id=?",
            (package_id,),
        )
    ]
    for handover_node in handover_nodes:
        owned = expand_ranges((r[0], r[1]) for r in resp_map.get(handover_node, []))
        seqs = [
            row["seq"]
            for row in conn.execute(
                "SELECT e.seq FROM entries e JOIN files f ON f.id=e.file_id"
                " WHERE f.package_id=? AND f.handover_node=?",
                (package_id, handover_node),
            )
        ]
        if seqs:
            scope.update(set(range(min(seqs), max(seqs) + 1)) & owned)
    return scope


def progress_chain(
    scope: set[int],
    clean_done: set[int],
) -> tuple[int | None, int | None, int | None]:
    """计算可继续序号。

    从区段最小序号开始，逐个序号检查：只有既在负责范围内、又已干净办结（已
    接纳且无争议）的序号才能续上；一旦遇到空缺或争议立即停下，绝不跨过去。

    返回 (可继续序号, 连续办结末序号, 阻断序号)。
    """
    if not scope:
        return None, None, None
    cursor = min(scope)
    last_clean: int | None = None
    while cursor in scope:
        if cursor not in clean_done:
            return cursor, last_clean, cursor
        last_clean = cursor
        cursor += 1
    # 走到负责范围之外（区段本身到此结束），下一个序号留给后续区段判断。
    return cursor, last_clean, None


# --------------------------------------------------------------------------- #
# 受理单视图组装
# --------------------------------------------------------------------------- #
def build_receipt(conn: sqlite3.Connection, package_row: sqlite3.Row) -> dict[str, Any]:
    sources = collect_sources(conn)
    disputes = disputed_seqs(sources)
    confirmed = confirmed_map(conn)
    resp_map = responsibility_map(conn)

    file_rows = conn.execute(
        "SELECT * FROM files WHERE package_id=? ORDER BY id", (package_row["id"],)
    ).fetchall()
    files: list[dict[str, Any]] = []
    for file_row in file_rows:
        entry_rows = conn.execute(
            "SELECT seq, result, handover_node FROM entries WHERE file_id=? ORDER BY seq",
            (file_row["id"],),
        ).fetchall()
        seqs = [row["seq"] for row in entry_rows]
        files.append(
            {
                "file_code": file_row["file_code"],
                "handover_node": file_row["handover_node"],
                "received_at": file_row["received_at"],
                "sequences": seqs,
            }
        )

    handover_nodes = sorted({f["handover_node"] for f in files})
    # 已划交范围按本包实际交出的序号跨度计算（含空缺、与负责区段相交），
    # 未随包交出的负责区段不计入受理单，也不会被误报为空缺。
    scope = handed_scope_for_package(conn, package_row["id"], resp_map)

    delivered = {row["seq"] for row in delivered_rows(conn) if row["seq"] in scope}
    gaps = sorted(scope - delivered)
    package_disputes = sorted(seq for seq in disputes if seq in scope)
    clean_done = {seq for seq in delivered if seq not in disputes}

    next_seq, last_clean, blocked_at = progress_chain(scope, clean_done)

    return {
        "package_code": package_row["package_code"],
        "receiver_node": package_row["receiver_node"],
        "created_at": package_row["created_at"],
        "updated_at": package_row["updated_at"],
        "files": files,
        "handover_nodes": handover_nodes,
        "received_sequences": sorted(delivered),
        "gap_sequences": gaps,
        "disputed_sequences": package_disputes,
        "confirmed_sequences": sorted(confirmed),
        "resumable_seq": next_seq,
        "continuous_done_seq": last_clean,
        "blocked_at": blocked_at,
        "sources": {str(seq): sources[seq] for seq in sorted(sources)},
    }


# --------------------------------------------------------------------------- #
# 路由：区段责任登记
# --------------------------------------------------------------------------- #
@router.post("/responsibilities")
def register_responsibility(item: ResponsibilityInput) -> dict[str, Any]:
    if item.seq_from > item.seq_to:
        raise HTTPException(422, "区段起点不能大于终点")
    with database() as conn:
        conn.execute(
            "INSERT OR IGNORE INTO responsibilities(node, seq_from, seq_to, created_at)"
            " VALUES (?,?,?,?)",
            (item.node, item.seq_from, item.seq_to, now()),
        )
    return {"ok": True, **item.model_dump()}


@router.get("/responsibilities")
def list_responsibilities(node: str | None = None) -> dict[str, Any]:
    with database() as conn:
        resp_map = responsibility_map(conn)
    nodes = [node] if node else sorted(resp_map)
    return {
        "nodes": [
            {"node": name, "ranges": resp_map.get(name, [])}
            for name in nodes
        ]
    }


# --------------------------------------------------------------------------- #
# 路由：离线交班包导入（幂等）并签发受理单
# --------------------------------------------------------------------------- #
@router.post("/packages")
def import_package(item: PackageInput) -> dict[str, Any]:
    with database() as conn:
        resp_map = responsibility_map(conn)

        # 只受理交出节点负责过的区段：任何越界序号整体拒收。
        rejected: list[dict[str, Any]] = []
        for file_item in item.files:
            owned = expand_ranges(
                (r[0], r[1]) for r in resp_map.get(file_item.handover_node, [])
            )
            for entry in file_item.entries:
                if entry.seq not in owned:
                    rejected.append(
                        {
                            "file_code": file_item.file_code,
                            "handover_node": file_item.handover_node,
                            "seq": entry.seq,
                        }
                    )
        if rejected:
            raise HTTPException(
                409,
                detail={
                    "message": "存在交出节点未负责过的区段，整份交班包不予受理",
                    "rejected": rejected,
                },
            )

        # 同一文件编号若此前已由别的交班包签收，不能再挂到新包。
        for file_item in item.files:
            row = conn.execute(
                "SELECT package_id FROM files WHERE file_code=?",
                (file_item.file_code,),
            ).fetchone()
            if row is not None:
                package_row = conn.execute(
                    "SELECT * FROM packages WHERE id=?", (row["package_id"],)
                ).fetchone()
                if package_row["package_code"] != item.package_code:
                    raise HTTPException(
                        409,
                        detail=(
                            f"文件 {file_item.file_code} 已由交班包 "
                            f"{package_row['package_code']} 签收，可通过查询接口回查"
                        ),
                    )

        ts = now()
        conn.execute(
            "INSERT INTO packages(package_code, receiver_node, created_at, updated_at)"
            " VALUES (?,?,?,?) ON CONFLICT(package_code) DO UPDATE SET updated_at=excluded.updated_at",
            (item.package_code, item.receiver_node, ts, ts),
        )
        package_row = conn.execute(
            "SELECT * FROM packages WHERE package_code=?", (item.package_code,)
        ).fetchone()

        duplicate = False
        accepted_sequences: list[int] = []
        duplicate_sequences: list[int] = []
        for file_item in item.files:
            conn.execute(
                "INSERT OR IGNORE INTO files(file_code, package_id, handover_node, received_at)"
                " VALUES (?,?,?,?)",
                (file_item.file_code, package_row["id"], file_item.handover_node, ts),
            )
            file_row = conn.execute(
                "SELECT * FROM files WHERE file_code=?", (file_item.file_code,)
            ).fetchone()
            for entry in file_item.entries:
                cursor = conn.execute(
                    "INSERT OR IGNORE INTO entries"
                    "(file_id, seq, result, handover_node, received_at) VALUES (?,?,?,?,?)",
                    (
                        file_row["id"],
                        entry.seq,
                        entry.result,
                        file_item.handover_node,
                        ts,
                    ),
                )
                if cursor.rowcount:
                    accepted_sequences.append(entry.seq)
                else:
                    duplicate = True
                    duplicate_sequences.append(entry.seq)

        receipt = build_receipt(conn, package_row)
        receipt["duplicate"] = duplicate
        receipt["newly_accepted_sequences"] = sorted(set(accepted_sequences))
        receipt["duplicate_sequences"] = sorted(set(duplicate_sequences))
        return receipt


@router.get("/packages")
def list_packages() -> dict[str, Any]:
    with database() as conn:
        rows = conn.execute("SELECT package_code FROM packages ORDER BY id").fetchall()
        return {"packages": [row["package_code"] for row in rows]}


@router.get("/packages/{package_code}")
def get_package(package_code: str) -> dict[str, Any]:
    with database() as conn:
        package_row = conn.execute(
            "SELECT * FROM packages WHERE package_code=?", (package_code,)
        ).fetchone()
        if package_row is None:
            raise HTTPException(404, f"离线交班包 {package_code} 未受理")
        return build_receipt(conn, package_row)


# --------------------------------------------------------------------------- #
# 路由：已收文件与节点回查
# --------------------------------------------------------------------------- #
@router.get("/files")
def list_files(file_code: str | None = None, node: str | None = None) -> dict[str, Any]:
    with database() as conn:
        sql = (
            "SELECT f.file_code, f.handover_node, f.received_at, p.package_code,"
            " (SELECT GROUP_CONCAT(seq) FROM entries WHERE file_id=f.id) AS seq_list"
            " FROM files f JOIN packages p ON p.id=f.package_id"
        )
        clauses: list[str] = []
        params: list[Any] = []
        if file_code:
            clauses.append("f.file_code=?")
            params.append(file_code)
        if node:
            clauses.append("f.handover_node=?")
            params.append(node)
        if clauses:
            sql += " WHERE " + " AND ".join(clauses)
        sql += " ORDER BY f.id"
        items = []
        for row in conn.execute(sql, params):
            items.append(
                {
                    "file_code": row["file_code"],
                    "package_code": row["package_code"],
                    "handover_node": row["handover_node"],
                    "received_at": row["received_at"],
                    "sequences": [
                        int(value) for value in (row["seq_list"] or "").split(",") if value
                    ],
                }
            )
        return {"files": items}


# --------------------------------------------------------------------------- #
# 路由：接手节点确认进度（已确认的进度保留，不允许覆盖）
# --------------------------------------------------------------------------- #
@router.post("/confirmations")
def confirm_seq(item: ConfirmInput) -> dict[str, Any]:
    with database() as conn:
        existing = conn.execute(
            "SELECT * FROM confirmed WHERE seq=?", (item.seq,)
        ).fetchone()
        if existing is not None:
            if existing["result"] != item.result:
                raise HTTPException(
                    409,
                    detail={
                        "message": "序号已确认另一结果，已确认进度必须保留，不予覆盖",
                        "seq": item.seq,
                        "existing": {
                            "result": existing["result"],
                            "node": existing["node"],
                        },
                    },
                )
            return {
                "ok": True,
                "duplicate": True,
                "preserved": True,
                "confirmation": confirmed_map(conn)[item.seq],
            }
        conn.execute(
            "INSERT INTO confirmed(seq, result, node, source, confirmed_at)"
            " VALUES (?,?,?,?,?)",
            (item.seq, item.result, item.node, item.source, now()),
        )
        return {
            "ok": True,
            "duplicate": False,
            "preserved": False,
            "confirmation": confirmed_map(conn)[item.seq],
        }


# --------------------------------------------------------------------------- #
# 路由：序号来源查询（同一序号的不同来源分别可查）
# --------------------------------------------------------------------------- #
@router.get("/sequences/{seq}")
def get_sequence(seq: int) -> dict[str, Any]:
    with database() as conn:
        sources = collect_sources(conn)
        if seq not in sources:
            raise HTTPException(404, f"序号 {seq} 暂无任何来源")
        disputes = disputed_seqs(sources)
        confirmed = confirmed_map(conn)
        return {
            "seq": seq,
            "sources": sources[seq],
            "disputed": seq in disputes,
            "confirmed": confirmed.get(seq),
        }


# --------------------------------------------------------------------------- #
# 路由：节点可办范围（已划交区段 vs 未交付补办责任，空缺/争议不跨段）
# --------------------------------------------------------------------------- #
@router.get("/nodes/{node}/workable")
def node_workable(node: str) -> dict[str, Any]:
    with database() as conn:
        resp_map = responsibility_map(conn)
        sources = collect_sources(conn)
        disputes = disputed_seqs(sources)
        confirmed = confirmed_map(conn)

        # 该节点作为交出节点负责过的区段。
        own_ranges = [tuple(r) for r in resp_map.get(node, [])]
        own_scope = expand_ranges(own_ranges)
        delivered_by_node = {
            row["seq"]
            for row in delivered_rows(conn)
            if row["handover_node"] == node
        }
        all_delivered = {row["seq"] for row in delivered_rows(conn)}

        # 已随离线交班包划交的区段。无论查询的是交出节点还是接手节点，都按
        # 各包实际交出的序号跨度（含空缺、与负责区段相交）取并集；从未随包
        # 交出的负责区段不算已划交，仍保留原班补办责任。
        relevant_packages = conn.execute(
            """
            SELECT DISTINCT p.id FROM packages p
            LEFT JOIN files f ON f.package_id = p.id
            WHERE p.receiver_node=? OR f.handover_node=?
            """,
            (node, node),
        ).fetchall()
        received_scope: set[int] = set()
        for package_row in relevant_packages:
            received_scope.update(
                handed_scope_for_package(conn, package_row["id"], resp_map)
            )

        # 已划交范围内，凡已干净办结（不论由哪个节点交付）的序号都不再可办。
        clean_done_in_scope = {
            seq
            for seq in received_scope
            if seq not in disputes and seq in all_delivered
        }
        # 原班补办：负责过、尚未交付、且尚未随交班包划交的序号。已划交区段即便
        # 空缺也归接手节点续办，未交付且未划交的区段仍由原班补办。
        remedial = sorted(own_scope - delivered_by_node - received_scope)
        # 接手可办：已划交范围内，尚未干净办结、且无争议的序号。
        receiver_workable = sorted(
            seq
            for seq in received_scope
            if seq not in disputes and seq not in clean_done_in_scope
        )

        # 可办范围按连续区段呈现，空缺和争议天然不会把两端连成一段。
        return {
            "node": node,
            "receiver_ranges": merge_ranges(
                (seq, seq) for seq in receiver_workable
            ),
            "remedial_ranges": merge_ranges((seq, seq) for seq in remedial),
            "delivered_ranges": merge_ranges((seq, seq) for seq in delivered_by_node),
            "disputed_sequences": sorted(seq for seq in disputes if seq in received_scope),
            "confirmed_sequences": sorted(confirmed),
        }


# --------------------------------------------------------------------------- #
# 路由：消费进度读取受理单登记的可继续序号
# --------------------------------------------------------------------------- #
@router.get("/progress")
def consumption_progress(node: str | None = None) -> dict[str, Any]:
    with database() as conn:
        resp_map = responsibility_map(conn)
        sources = collect_sources(conn)
        disputes = disputed_seqs(sources)
        confirmed = confirmed_map(conn)

        # 进度按（接手节点 -> 交班包）读取离线交班受理单登记的可继续序号。
        package_rows = conn.execute("SELECT * FROM packages ORDER BY id").fetchall()
        if node:
            package_rows = [r for r in package_rows if r["receiver_node"] == node]

        receipts = []
        for package_row in package_rows:
            receipt = build_receipt(conn, package_row)
            receipts.append(
                {
                    "package_code": receipt["package_code"],
                    "receiver_node": receipt["receiver_node"],
                    "resumable_seq": receipt["resumable_seq"],
                    "continuous_done_seq": receipt["continuous_done_seq"],
                    "blocked_at": receipt["blocked_at"],
                    "gap_sequences": receipt["gap_sequences"],
                    "disputed_sequences": receipt["disputed_sequences"],
                }
            )
        return {
            "node": node,
            "confirmed": list(confirmed.values()),
            "receipts": receipts,
        }
