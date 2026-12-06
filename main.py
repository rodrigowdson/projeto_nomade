import os
import sys
import threading
from http.server import ThreadingHTTPServer

from storage import init_db, scan_folder_worker
from sync import sync_worker
from web import create_handler, get_local_ip


def main() -> None:
    # Uso: python3 main.py <NOME_NO> <PORTA> <IP_OUTRO_NOTEBOOK:PORTA>
    node_name = sys.argv[1] if len(sys.argv) > 1 else "No_A"
    port = int(sys.argv[2]) if len(sys.argv) > 2 else 5000
    peer_addr = sys.argv[3] if len(sys.argv) > 3 else ""

    db_file = f"memoria_{node_name.lower()}.db"
    sync_dir = f"arquivos_{node_name.lower()}"

    init_db(db_file, sync_dir)

    watcher = threading.Thread(
        target=scan_folder_worker,
        args=(db_file, sync_dir, node_name),
        daemon=True,
    )
    watcher.start()

    worker = threading.Thread(
        target=sync_worker,
        args=(db_file, sync_dir, node_name, peer_addr),
        daemon=True,
    )
    worker.start()

    handler_cls = create_handler(db_file, sync_dir, node_name, port, peer_addr)
    print(f"=== {node_name} rodando em http://{get_local_ip()}:{port} ===")
    print(f"=== Pasta monitorada: {os.path.abspath(sync_dir)} ===")
    server = ThreadingHTTPServer(("0.0.0.0", port), handler_cls)
    server.serve_forever()


if __name__ == "__main__":
    main()
