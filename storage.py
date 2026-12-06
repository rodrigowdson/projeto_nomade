import base64
import hashlib
import json
import os
import sqlite3
import threading
import time

DB_LOCK = threading.Lock()

# Cache em memória para evitar re-enfileirar arquivos que acabaram de ser escritos pela sincronização
KNOWN_FILE_HASHES: dict[str, str] = {}

STATE = {
    "peer_online": False,
    "last_sync": "Nunca sincronizado",
    "logs": [],
}


def add_log(msg: str) -> None:
    timestamp = time.strftime("%H:%M:%S")
    STATE["logs"].insert(0, f"[{timestamp}] {msg}")
    STATE["logs"] = STATE["logs"][:20]


def get_db(db_file: str) -> sqlite3.Connection:
    conn = sqlite3.connect(db_file, timeout=10, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("PRAGMA synchronous=NORMAL;")
    return conn


def init_db(db_file: str, sync_dir: str) -> None:
    os.makedirs(sync_dir, exist_ok=True)
    with DB_LOCK:
        conn = get_db(db_file)
        conn.execute("""
            CREATE TABLE IF NOT EXISTS arquivos (
                filename TEXT PRIMARY KEY,
                size_bytes INTEGER NOT NULL,
                preview TEXT NOT NULL,
                file_b64 TEXT NOT NULL,
                vector_clock TEXT NOT NULL,
                updated_at REAL NOT NULL,
                origin_node TEXT NOT NULL,
                sha256 TEXT NOT NULL,
                sync_status TEXT NOT NULL,
                observacao TEXT DEFAULT ''
            )
        """)
        conn.execute("""
            CREATE TABLE IF NOT EXISTS fila_store_forward (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                filename TEXT NOT NULL,
                criado_em REAL NOT NULL,
                enviado INTEGER DEFAULT 0
            )
        """)
        rows = conn.execute("SELECT filename, sha256 FROM arquivos").fetchall()
        for r in rows:
            KNOWN_FILE_HASHES[r["filename"]] = r["sha256"]
        conn.commit()
        conn.close()
    add_log(f"Banco SQLite (WAL) iniciado | Pasta monitorada: '{sync_dir}/'.")


def compute_bytes_hash(raw_bytes: bytes) -> str:
    return hashlib.sha256(raw_bytes).hexdigest()


def make_preview(filename: str, raw_bytes: bytes) -> str:
    try:
        text = raw_bytes.decode("utf-8")
        clean = " ".join(text.strip().split())
        return (clean[:70] + "...") if len(clean) > 70 else (clean or "(arquivo vazio)")
    except UnicodeDecodeError:
        return f"[Arquivo binário: {len(raw_bytes)} bytes]"


def compute_global_hash(files: list[dict]) -> str:
    if not files:
        return "0" * 16
    concat = "".join(
        f"{f['filename']}:{f['sha256']}"
        for f in sorted(files, key=lambda x: x["filename"])
    )
    return hashlib.sha256(concat.encode("utf-8")).hexdigest()[:16].upper()


def register_local_file(
    db_file: str,
    sync_dir: str,
    node_name: str,
    filename: str,
    raw_bytes: bytes,
    write_to_disk: bool = False,
) -> None:
    """Persiste arquivo no SQLite (WAL), grava na pasta se solicitado e enfileira no Store-and-Forward."""
    start = time.perf_counter()
    safe_name = os.path.basename(filename)
    file_hash = compute_bytes_hash(raw_bytes)

    if write_to_disk:
        os.makedirs(sync_dir, exist_ok=True)
        full_path = os.path.join(sync_dir, safe_name)
        with open(full_path, "wb") as f:
            f.write(raw_bytes)

    KNOWN_FILE_HASHES[safe_name] = file_hash
    b64_data = base64.b64encode(raw_bytes).decode("ascii")
    preview = make_preview(safe_name, raw_bytes)
    size_bytes = len(raw_bytes)

    with DB_LOCK:
        conn = get_db(db_file)
        row = conn.execute(
            "SELECT vector_clock FROM arquivos WHERE filename = ?", (safe_name,)
        ).fetchone()
        vc = json.loads(row["vector_clock"]) if row else {}
        vc[node_name] = vc.get(node_name, 0) + 1

        now = time.time()
        vc_str = json.dumps(vc, ensure_ascii=False)

        conn.execute("""
            INSERT INTO arquivos (
                filename, size_bytes, preview, file_b64, vector_clock, updated_at,
                origin_node, sha256, sync_status, observacao
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'PENDENTE', 'Retido na fila Store-and-Forward')
            ON CONFLICT(filename) DO UPDATE SET
                size_bytes=excluded.size_bytes,
                preview=excluded.preview,
                file_b64=excluded.file_b64,
                vector_clock=excluded.vector_clock,
                updated_at=excluded.updated_at,
                origin_node=excluded.origin_node,
                sha256=excluded.sha256,
                sync_status='PENDENTE',
                observacao='Modificação local retida na fila Store-and-Forward'
        """, (safe_name, size_bytes, preview, b64_data, vc_str, now, node_name, file_hash))

        conn.execute(
            "INSERT INTO fila_store_forward (filename, criado_em, enviado) VALUES (?, ?, 0)",
            (safe_name, now),
        )
        conn.commit()
        conn.close()

    elapsed_ms = (time.perf_counter() - start) * 1000
    add_log(f"Arquivo '{safe_name}' ({size_bytes} B) persistido em {elapsed_ms:.2f} ms | PENDENTE.")


def scan_folder_worker(db_file: str, sync_dir: str, node_name: str) -> None:
    """Monitora continuamente a pasta local por arquivos criados/editados no Bloco de Notas ou explorador."""
    while True:
        time.sleep(1.5)
        if not os.path.exists(sync_dir):
            continue
        try:
            for entry in os.listdir(sync_dir):
                # Ignora arquivos ocultos ou temporários de editores (.swp, ~, .tmp)
                if entry.startswith(".") or entry.endswith("~") or entry.endswith(".tmp"):
                    continue
                full_path = os.path.join(sync_dir, entry)
                if not os.path.isfile(full_path):
                    continue

                with open(full_path, "rb") as f:
                    raw_bytes = f.read()

                current_hash = compute_bytes_hash(raw_bytes)
                if KNOWN_FILE_HASHES.get(entry) != current_hash:
                    register_local_file(
                        db_file, sync_dir, node_name, entry, raw_bytes, write_to_disk=False
                    )
        except Exception as exc:
            add_log(f"Aviso ao ler pasta local: {exc}")


def get_all_files(db_file: str) -> tuple[list[dict], int]:
    with DB_LOCK:
        conn = get_db(db_file)
        rows = conn.execute("SELECT * FROM arquivos ORDER BY filename ASC").fetchall()
        pending_count = conn.execute(
            "SELECT COUNT(*) as c FROM fila_store_forward WHERE enviado = 0"
        ).fetchone()["c"]
        conn.close()
    return [dict(r) for r in rows], pending_count
