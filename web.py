import html
import json
import os
import socket
import time
from http.server import BaseHTTPRequestHandler
from urllib.parse import parse_qs

from storage import (
    STATE,
    compute_global_hash,
    get_all_files,
    register_local_file,
)
from sync import apply_remote_files


def get_local_ip() -> str:
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.connect(("10.255.255.255", 1))
        ip = s.getsockname()[0]
        s.close()
        return ip
    except Exception:
        return "127.0.0.1"


def build_dynamic_fragments(db_file: str) -> dict:
    files, pending = get_all_files(db_file)
    global_hash = compute_global_hash(files)
    online = STATE["peer_online"]

    status_badge = (
        "<span style='background:#1e8449;color:#fff;padding:5px 12px;border-radius:14px;font-weight:bold;'>ONLINE (Peer Conectado)</span>"
        if online
        else "<span style='background:#c0392b;color:#fff;padding:5px 12px;border-radius:14px;font-weight:bold;'>OFF-GRID (Isolado / Sem Rede)</span>"
    )

    rows_html = ""
    for f in files:
        st_color = "#1e8449" if f["sync_status"] == "SINCRONIZADO" else "#d35400"
        rows_html += f"""
        <tr>
            <td><b>{html.escape(f['filename'])}</b></td>
            <td>{f['size_bytes']} B</td>
            <td>{html.escape(f['preview'])}</td>
            <td><code>{html.escape(f['vector_clock'])}</code></td>
            <td><code>{f['sha256'][:10]}...</code></td>
            <td style="color:{st_color};font-weight:bold;">{f['sync_status']}</td>
            <td style="font-size:12px;color:#555;">{html.escape(f['observacao'])}</td>
        </tr>
        """
    if not rows_html:
        rows_html = "<tr><td colspan='7' style='text-align:center;color:#777;'>Nenhum arquivo sincronizado ainda. Salve um arquivo na pasta ou use o formulário acima.</td></tr>"

    logs_html = "".join(
        f"<div style='padding:3px 0;border-bottom:1px solid #eee;'>{html.escape(l)}</div>"
        for l in STATE["logs"]
    )

    return {
        "status_badge": status_badge,
        "pending": f"{pending} pendente(s)",
        "global_hash": global_hash,
        "last_sync": STATE["last_sync"],
        "rows_html": rows_html,
        "logs_html": logs_html,
    }


def create_handler(db_file: str, sync_dir: str, node_name: str, port: int, peer_addr: str):
    abs_sync_dir = os.path.abspath(sync_dir)

    class MemoriaHandler(BaseHTTPRequestHandler):
        def log_message(self, format, *args):
            pass

        def do_GET(self):
            if self.path == "/api/state":
                payload = json.dumps(build_dynamic_fragments(db_file), ensure_ascii=False).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json; charset=utf-8")
                self.end_headers()
                self.wfile.write(payload)
                return

            if self.path == "/" or self.path.startswith("/?"):
                frag = build_dynamic_fragments(db_file)

                page = f"""<!DOCTYPE html>
<html lang="pt-BR">
<head>
    <meta charset="UTF-8">
    <title>A Memória - {html.escape(node_name)}</title>
    <style>
        body {{ font-family: Arial, sans-serif; background: #f4f6f9; color: #1c2833; margin: 0; padding: 20px; }}
        .container {{ max-width: 1100px; margin: auto; }}
        .header {{ background: #2c3e50; color: #fff; padding: 18px 24px; border-radius: 8px; display: flex; justify-content: space-between; align-items: center; }}
        .banner {{ background: #ebf3fa; border-left: 4px solid #2980b9; padding: 12px 16px; border-radius: 6px; margin: 14px 0; font-size: 14px; }}
        .cards {{ display: grid; grid-template-columns: repeat(4, 1fr); gap: 12px; margin: 14px 0; }}
        .card {{ background: #fff; padding: 14px; border-radius: 8px; box-shadow: 0 1px 4px rgba(0,0,0,0.08); }}
        .card small {{ color: #666; display: block; margin-bottom: 4px; }}
        .card strong {{ font-size: 16px; }}
        .box {{ background: #fff; padding: 18px; border-radius: 8px; box-shadow: 0 1px 4px rgba(0,0,0,0.08); margin-bottom: 16px; }}
        input, textarea {{ width: 100%; padding: 8px; margin: 6px 0 12px 0; border: 1px solid #ccc; border-radius: 4px; box-sizing: border-box; }}
        button {{ background: #2980b9; color: #fff; border: none; padding: 10px 18px; border-radius: 4px; cursor: pointer; font-weight: bold; }}
        button:hover {{ background: #1f618d; }}
        table {{ width: 100%; border-collapse: collapse; font-size: 14px; }}
        th, td {{ border-bottom: 1px solid #ddd; padding: 10px 8px; text-align: left; }}
        th {{ background: #eaecee; }}
        .logs {{ font-family: monospace; font-size: 12px; max-height: 170px; overflow-y: auto; background: #fafafa; padding: 10px; border: 1px solid #e0e0e0; }}
    </style>
</head>
<body>
<div class="container">
    <div class="header">
        <div>
            <h2 style="margin:0;">Projeto Nômade — Camada A Memória ({html.escape(node_name)})</h2>
            <small>IP Local: {get_local_ip()}:{port} | Peer Alvo: {html.escape(peer_addr or 'Não definido')}</small>
        </div>
        <div id="status-badge">{frag['status_badge']}</div>
    </div>

    <div class="banner">
        <b>Pasta Sincronizada no Computador:</b> <code>{html.escape(abs_sync_dir)}</code><br>
        Qualquer arquivo <code>.txt</code> (ou outro formato) criado, editado ou colado dentro dessa pasta usando o Bloco de Notas / Editor será detectado automaticamente e replicado para o outro nó!
    </div>

    <div class="cards">
        <div class="card"><small>Fila Store-and-Forward</small><strong id="card-pending">{frag['pending']}</strong></div>
        <div class="card"><small>Hash Global SHA-256</small><strong><code id="card-hash">{frag['global_hash']}</code></strong></div>
        <div class="card"><small>Persistência Local</small><strong>SQLite (Modo WAL)</strong></div>
        <div class="card"><small>Última Sincronização</small><strong id="card-sync">{frag['last_sync']}</strong></div>
    </div>

    <div class="box">
        <h3 style="margin-top:0;">Criar / Editar Arquivo .txt Rápido (Opcional via Navegador)</h3>
        <form method="POST" action="/save">
            <div style="display:grid;grid-template-columns:1fr 2fr;gap:12px;">
                <div>
                    <label><b>Nome do Arquivo:</b></label>
                    <input type="text" name="filename" value="relatorio.txt" required>
                </div>
                <div>
                    <label><b>Conteúdo de Texto:</b></label>
                    <input type="text" name="conteudo" placeholder="Digite o texto para salvar no arquivo .txt..." required>
                </div>
            </div>
            <button type="submit">Gravar Arquivo na Pasta e Enfileirar</button>
        </form>
    </div>

    <div class="box">
        <h3 style="margin-top:0;">Arquivos na Pasta Sincronizada e Controle de Versões</h3>
        <table>
            <thead>
                <tr>
                    <th>Arquivo</th>
                    <th>Tamanho</th>
                    <th>Prévia do Conteúdo</th>
                    <th>Vector Clock</th>
                    <th>SHA-256</th>
                    <th>Status</th>
                    <th>Auditoria</th>
                </tr>
            </thead>
            <tbody id="files-tbody">{frag['rows_html']}</tbody>
        </table>
    </div>

    <div class="box">
        <h3 style="margin-top:0;">Log de Eventos e Replicação Store-and-Forward</h3>
        <div class="logs" id="logs-box">{frag['logs_html']}</div>
    </div>
</div>

<script>
setInterval(async () => {{
    try {{
        const res = await fetch('/api/state');
        if (!res.ok) return;
        const data = await res.json();
        document.getElementById('status-badge').innerHTML = data.status_badge;
        document.getElementById('card-pending').textContent = data.pending;
        document.getElementById('card-hash').textContent = data.global_hash;
        document.getElementById('card-sync').textContent = data.last_sync;
        document.getElementById('files-tbody').innerHTML = data.rows_html;
        document.getElementById('logs-box').innerHTML = data.logs_html;
    }} catch (e) {{}}
}}, 2000);
</script>
</body>
</html>"""
                self.send_response(200)
                self.send_header("Content-Type", "text/html; charset=utf-8")
                self.end_headers()
                self.wfile.write(page.encode("utf-8"))
            else:
                self.send_response(404)
                self.end_headers()

        def do_POST(self):
            length = int(self.headers.get("Content-Length", 0))
            body = self.rfile.read(length).decode("utf-8")

            if self.path == "/save":
                params = parse_qs(body)
                filename = params.get("filename", ["nota.txt"])[0].strip()
                if not os.path.splitext(filename)[1]:
                    filename += ".txt"
                conteudo = params.get("conteudo", [""])[0]
                register_local_file(
                    db_file,
                    sync_dir,
                    node_name,
                    filename,
                    conteudo.encode("utf-8"),
                    write_to_disk=True,
                )
                self.send_response(303)
                self.send_header("Location", "/")
                self.end_headers()

            elif self.path == "/api/sync":
                data = json.loads(body)
                STATE["peer_online"] = True
                STATE["last_sync"] = time.strftime("%H:%M:%S")
                apply_remote_files(db_file, sync_dir, data.get("files", []))
                local_files, _ = get_all_files(db_file)
                resp = json.dumps({"sender": node_name, "files": local_files}).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.end_headers()
                self.wfile.write(resp)

    return MemoriaHandler
