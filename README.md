# Projeto Nômade — Camada A Memória

Implementação em Python de uma camada de persistência local e sincronização assíncrona de dados projetada para infraestruturas *off-grid* e ambientes sem conexão contínua com a Internet.

O sistema permite que dispositivos autônomos (nós) criem, editem e armazenem arquivos localmente durante períodos de isolamento completo, propagando as alterações de forma determinística assim que um enlace de rede local entre pares se torna disponível.

---

## Principais Funcionalidades

* **Persistência Local Transacional:** Armazenamento de metadados, histórico de eventos e conteúdo em **SQLite configurado em modo WAL (*Write-Ahead Logging*)**, garantindo gravações concorrentes de baixa latência.
* **Fila *Store-and-Forward*:** Retenção local das operações pendentes durante o isolamento de rede (`OFF-GRID`), com drenagem automática após a reconexão.
* **Controle de Causalidade e Resolução de Conflitos:** Rastreamento de versões por meio de **Relógios Vetoriais (*Vector Clocks*)** combinado com política determinística **Last-Write-Wins (LWW)** para desempate de edições simultâneas.
* **Monitoramento de Pastas Reais:** Detecção automática (a cada $1,5\text{ s}$) de arquivos criados, modificados ou colados nos diretórios físicos do sistema operacional (`arquivos_no_a/`, `arquivos_no_b/`).
* **Integridade Binária:** Validação de arquivos individuais e do estado global do nó utilizando hashes criptográficos **SHA-256** (evitando loops de re-enfileiramento).
* **Painel Web Local em Tempo Real:** Interface web embarcada (atualizada via Fetch API sem recarregar a página) para monitoramento de status, fila de sincronização, hash global e logs de auditoria.

---

## Estrutura do Projeto

O protótipo foi desenvolvido utilizando exclusivamente a biblioteca padrão do **Python 3.10+**, sem dependência de pacotes externos:

```text
projeto_nomade/
├── main.py          # Ponto de entrada: inicializa o banco, threads e servidor HTTP
├── storage.py       # Gerenciamento SQLite (WAL), relógios vetoriais, SHA-256 e watcher de pastas
├── sync.py          # Worker de sincronização assíncrona e resolução de conflitos (LWW)
├── web.py           # Interface web local e endpoints REST (/api/state, /api/sync, /save)
└── README.md        # Documentação do projeto
```

*(Durante a execução, cada nó cria automaticamente seu banco `memoria_<nome_do_no>.db` e sua pasta monitorada `arquivos_<nome_do_no>/`.)*

---

## Como Executar

### 1. Pré-requisitos
* **Python 3.10 ou superior** instalado no Linux, Windows ou macOS.
* Porta TCP configurada (padrão `5000`) liberada no firewall local entre os dispositivos:
  ```bash
  sudo ufw allow 5000
  ```

### 2. Execução entre Dois Computadores (ou Host + Máquina Virtual)

1. **No Nó A (primeiro dispositivo)**, execute informando o nome do nó, a porta local e o endereço `IP:PORTA` do segundo dispositivo:
   ```bash
   python3 main.py No_A 5000 192.168.122.112:5000
   ```

2. **No Nó B (segundo dispositivo)**, execute apontando para o endereço `IP:PORTA` do primeiro dispositivo:
   ```bash
   python3 main.py No_B 5000 192.168.122.1:5000
   ```

3. **Acesse o painel web** no navegador de cada nó:
   ```text
   http://localhost:5000
   ```

### 3. Execução Local (Dois Nós na Mesma Máquina)
Para testar em um único computador utilizando dois terminais distintos:

* **Terminal 1 (Nó A):**
  ```bash
  python3 main.py No_A 5000 127.0.0.1:5001
  ```
* **Terminal 2 (Nó B):**
  ```bash
  python3 main.py No_B 5001 127.0.0.1:5000
  ```

### 4. Simulação Multi-Nó com Docker (Bancada Raspberry Pi 4)
Para reproduzir uma malha isolada de 3 nós com restrição de recursos ($4\text{ GB}$ de RAM e $1,5$ vCPU por nó):

```bash
# Criar rede interna sem acesso à Internet
docker network create --internal rede_nomade

# Subir os três nós da malha
docker run -d --name no_a --network rede_nomade --memory="4g" --cpus="1.5" -p 5000:5000 -v $(pwd):/app -w /app python:3.11-slim python3 main.py No_A 5000 no_b:5000
docker run -d --name no_b --network rede_nomade --memory="4g" --cpus="1.5" -p 5001:5000 -v $(pwd):/app -w /app python:3.11-slim python3 main.py No_B 5000 no_a:5000
docker run -d --name no_c --network rede_nomade --memory="4g" --cpus="1.5" -p 5002:5000 -v $(pwd):/app -w /app python:3.11-slim python3 main.py No_C 5000 no_a:5000
```

---

## Roteiro de Teste *Off-Grid* e Resolução de Conflitos

1. **Estado Online:** Com ambos os nós ativos, verifique no painel web que o indicador exibe **`ONLINE (Peer Conectado)`** e que o **Hash Global SHA-256** é idêntico nos dois lados.
2. **Simulação de Isolamento (*Off-Grid*):** Desconecte a interface de rede entre os nós (desmarcando o link da VM no QEMU/KVM, desligando o Wi-Fi ou rodando `docker network disconnect rede_nomade no_b`). O painel mudará automaticamente para **`OFF-GRID (Isolado / Sem Rede)`**.
3. **Edição Concorrente:**
   * Na pasta `arquivos_no_a/`, crie ou edite um arquivo `relatorio.txt` com um texto qualquer.
   * Na pasta `arquivos_no_b/`, edite o mesmo arquivo `relatorio.txt` com um conteúdo diferente.
   * Observe que ambos os nós registram as alterações localmente com status **`PENDENTE`** na fila *store-and-forward*.
4. **Reconexão e Convergência:** Restabeleça o enlace de rede entre os nós. Em até $3\text{ segundos}$, os nós realizarão o *handshake*, detectarão a concorrência via relógios vetoriais, aplicarão o desempate **LWW** e atualizarão o arquivo físico com status **`SINCRONIZADO`** e o mesmo **Hash Global SHA-256**.

---

## Autores e Contexto Acadêmico

Projeto desenvolvido no âmbito da disciplina de **Engenharia de Software (FANS)** como componente de persistência e sincronização distribuída do **Projeto Nômade**.
