import base64
import json
import os
import time
from urllib.request import Request, urlopen

from storage import (
    DB_LOCK,
    KNOWN_FILE_HASHES,
    STATE,
    add_log,
    get_all_files,
    get_db,
)


def compare_vc(vc_local: dict, vc_remote: dict) -> str:
    """Compara dois relógios vetoriais para determinar relação de causalidade."""
    keys = set(vc_local.keys()) | set(vc_remote.keys())
    local_ge = all(vc_local.get(k, 0) >= vc_remote.get(k, 0) for k in keys)
    remote_ge = all(vc_remote.get(k, 0) >= vc_local.get(k, 0) for k in keys)

    if local_ge and remote_ge:
        return "EQUAL"
    if remote_ge and not local_ge:
        return "REMOTE_NEWER"
    if local_ge and not remote_ge:
        return "LOCAL_NEWER"
    return "CONFLICT"


def merge_vc(vc1: dict, vc2: dict) -> dict:
    keys = set(vc1.keys()) | set(vc2.keys())
    return {k: max(vc1.get(k, 0), vc2.get(k, 0)) for k in keys}


def write_physical_file(sync_dir: str, filename: str, file_b64: str, sha256_hex: str) -> None:
    os.makedirs(sync_dir, exist_ok=True)
    safe_name = os.path.basename(filename)
    KNOWN_FILE_HASHES[safe_name] = sha256_hex
    raw_bytes = base64.b64decode(file_b64.encode("ascii"))
    with open(os.path.join(sync_dir, safe_name), "wb") as f:
        f.write(raw_bytes)


def apply_remote_files(db_file: str, sync_dir: str, remote_files: list[dict]) -> int:
    changes = 0
    with DB_LOCK:
        conn = get_db(db_file)
        for rfile in remote_files:
            filename = rfile["filename"]
            lrow = conn.execute(
                "SELECT * FROM arquivos WHERE filename = ?", (filename,)
            ).fetchone()
            vc_remote = json.loads(rfile["vector_clock"])

            if not lrow:
                write_physical_file(sync_dir, filename, rfile["file_b64"], rfile["sha256"])
                conn.execute("""
                    INSERT INTO arquivos (
                        filename, size_bytes, preview, file_b64, vector_clock, updated_at,
                        origin_node, sha256, sync_status, observacao
                    )
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'SINCRONIZADO', 'Arquivo replicado do peer')
                """, (
                    filename,
                    rfile["size_bytes"],
                    rfile["preview"],
                    rfile["file_b64"],
                    rfile["vector_clock"],
                    rfile["updated_at"],
                    rfile["origin_node"],
                    rfile["sha256"],
                ))
                changes += 1
                add_log(f"Arquivo '{filename}' replicado para '{sync_dir}/'.")
            else:
                lfile = dict(lrow)
                vc_local = json.loads(lfile["vector_clock"])
                rel = compare_vc(vc_local, vc_remote)

                if rel == "EQUAL":
                    if lfile["sync_status"] != "SINCRONIZADO":
                        conn.execute(
                            "UPDATE arquivos SET sync_status='SINCRONIZADO', observacao='Convergência confirmada' WHERE filename=?",
                            (filename,),
                        )
                elif rel == "REMOTE_NEWER":
                    write_physical_file(sync_dir, filename, rfile["file_b64"], rfile["sha256"])
                    conn.execute("""
                        UPDATE arquivos SET size_bytes=?, preview=?, file_b64=?, vector_clock=?,
                        updated_at=?, origin_node=?, sha256=?, sync_status='SINCRONIZADO',
                        observacao='Atualizado via causalidade (Vector Clock)'
                        WHERE filename=?
                    """, (
                        rfile["size_bytes"],
                        rfile["preview"],
                        rfile["file_b64"],
                        rfile["vector_clock"],
                        rfile["updated_at"],
                        rfile["origin_node"],
                        rfile["sha256"],
                        filename,
                    ))
                    changes += 1
                    add_log(f"'{filename}' atualizado na pasta local via causalidade.")
                elif rel == "LOCAL_NEWER":
                    conn.execute(
                        "UPDATE arquivos SET sync_status='SINCRONIZADO', observacao='Versão local propagada' WHERE filename=?",
                        (filename,),
                    )
                elif rel == "CONFLICT":
                    merged_vc = json.dumps(merge_vc(vc_local, vc_remote), ensure_ascii=False)
                    remote_wins = (rfile["updated_at"], rfile["origin_node"]) > (
                        lfile["updated_at"],
                        lfile["origin_node"],
                    )
                    winner = rfile if remote_wins else lfile
                    obs = f"Conflito resolvido via LWW (venceu {winner['origin_node']})"
                    write_physical_file(sync_dir, filename, winner["file_b64"], winner["sha256"])
                    conn.execute("""
                        UPDATE arquivos SET size_bytes=?, preview=?, file_b64=?, vector_clock=?,
                        updated_at=?, origin_node=?, sha256=?, sync_status='SINCRONIZADO', observacao=?
                        WHERE filename=?
                    """, (
                        winner["size_bytes"],
                        winner["preview"],
                        winner["file_b64"],
                        merged_vc,
                        winner["updated_at"],
                        winner["origin_node"],
                        winner["sha256"],
                        obs,
                        filename,
                    ))
                    changes += 1
                    add_log(f"CONFLITO em '{filename}'! {obs}.")

        conn.execute("UPDATE fila_store_forward SET enviado = 1 WHERE enviado = 0")
        conn.commit()
        conn.close()
    return changes


def sync_worker(db_file: str, sync_dir: str, node_name: str, peer_addr: str) -> None:
    """Thread em segundo plano que detecta o peer e drena a fila Store-and-Forward."""
    while True:
        time.sleep(2.0)
        if not peer_addr:
            continue
        try:
            local_files, pending = get_all_files(db_file)
            t0 = time.perf_counter()
            payload = json.dumps({"sender": node_name, "files": local_files}).encode("utf-8")
            req = Request(
                f"http://{peer_addr}/api/sync",
                data=payload,
                headers={"Content-Type": "application/json"},
            )
            with urlopen(req, timeout=3.0) as resp:
                data = json.loads(resp.read().decode("utf-8"))
                was_offline = not STATE["peer_online"]
                STATE["peer_online"] = True
                STATE["last_sync"] = time.strftime("%H:%M:%S")
                if was_offline:
                    add_log(f"Enlace restabelecido com {peer_addr}! Iniciando handshake...")
                if pending > 0:
                    dt = time.perf_counter() - t0
                    add_log(f"Drenados {pending} item(ns) da fila Store-and-Forward em {dt:.2f} s.")
                apply_remote_files(db_file, sync_dir, data.get("files", []))
        except Exception:
            if STATE["peer_online"]:
                add_log(f"Enlace perdido com {peer_addr}. Entrando em modo OFF-GRID.")
            STATE["peer_online"] = False
