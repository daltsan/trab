#!/usr/bin/env python3
"""Back-end Web (FastAPI) do Sistema de Monitoramento BGP — Etapa 2.

Consome `bgp.updates`, `bgp.alertas` e `bgp.derivados`, expoe API REST + stream SSE
em tempo real (`/api/stream`), orquestra cenarios de demonstracao (YouTube 2008,
Convergencia/Transito e RIPE RIS Live) e serve o build estatico do front-end React.

    .venv/bin/python web/backend/servidor.py [--porta 8000] [--broker localhost:9092]
"""

import argparse
import asyncio
import json
import subprocess
import sys
import threading
import time
from collections import deque
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI, HTTPException, Query
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles

RAIZ = Path(__file__).resolve().parent.parent.parent
sys.path.insert(0, str(RAIZ))

from web.backend.nucleo import (  # noqa: E402
    DERIVADOS_CONHECIDOS,
    aplicar_evento,
    criar_estado,
    detalhe_prefixo,
    resumo_publico,
)

BROKER_PADRAO = "localhost:9092"
TOPICOS = ["bgp.updates", "bgp.alertas", "bgp.derivados"]
CATALOGO_ASN = RAIZ / "produtor" / "catalogo_asn.json"
DIST_FRONTEND = RAIZ / "web" / "frontend" / "dist"


def _carregar_catalogo() -> dict:
    if CATALOGO_ASN.exists():
        return json.loads(CATALOGO_ASN.read_text(encoding="utf-8"))
    return {}


def _notificar_derivado(msg: dict) -> str:
    tipo = msg.get("tipo")
    pref = msg.get("prefixo")
    rel = msg.get("relacao_allen")
    sufixo = f" [Allen: {rel}]" if rel else ""
    return f"[!] {str(tipo).upper()} {pref}{sufixo}"


class GerenciadorCenarios:
    """Dispara e encerra subprocessos do produtor.py a partir da interface Web."""

    def __init__(self, broker: str) -> None:
        self.broker = broker
        self._trava = threading.Lock()
        self._proc: subprocess.Popen | None = None
        self._cenario_ativo: str | None = None
        self._iniciado_em: float | None = None

    def status(self) -> dict:
        with self._trava:
            rodando = self._proc is not None and self._proc.poll() is None
            if not rodando:
                self._proc = None
            return {
                "ativo": self._cenario_ativo if rodando else None,
                "rodando": rodando,
                "iniciado_em": self._iniciado_em if rodando else None,
            }

    def parar(self) -> None:
        with self._trava:
            if self._proc is not None and self._proc.poll() is None:
                self._proc.terminate()
                try:
                    self._proc.wait(timeout=4)
                except subprocess.TimeoutExpired:
                    self._proc.kill()
            self._proc = None
            self._cenario_ativo = None
            self._iniciado_em = None

    def iniciar(self, cenario: str, velocidade: float = 240.0) -> dict:
        self.parar()
        py = sys.executable
        produtor = str(RAIZ / "produtor" / "produtor.py")

        if cenario == "youtube-2008":
            rib_json = RAIZ / "produtor" / "linha_base.json"
            if not rib_json.exists():
                subprocess.run(
                    [py, produtor, "--linha-base", str(RAIZ / "testes/dados/rib_youtube.jsonl"),
                     "--saida", str(rib_json)],
                    check=True,
                )
            subprocess.run(
                [py, produtor, "--publicar-contexto", "--broker", self.broker,
                 "--linha-base-json", str(rib_json), "--catalogo-asn", str(CATALOGO_ASN)],
                check=True,
            )
            cmd = [py, produtor, "--broker", self.broker,
                   "--arquivo", str(RAIZ / "testes/dados/hijack_youtube_completo.jsonl")]
            if velocidade > 0:
                cmd += ["--velocidade", str(velocidade)]
        elif cenario == "convergencia-transito":
            subprocess.run(
                [py, produtor, "--publicar-contexto", "--broker", self.broker,
                 "--catalogo-asn", str(CATALOGO_ASN)],
                check=True,
            )
            # Reproduz amostra_live (Path Hunting real) e transito_instavel (D5 real) em sequencia
            script = (
                "import subprocess, sys; "
                f"p={produtor!r}; b={self.broker!r}; "
                "subprocess.run([sys.executable, p, '--broker', b, '--arquivo', "
                f"{str(RAIZ / 'testes/dados/amostra_live.jsonl')!r}, '--velocidade', '2'], check=True); "
                "subprocess.run([sys.executable, p, '--broker', b, '--arquivo', "
                f"{str(RAIZ / 'testes/dados/transito_instavel.jsonl')!r}, '--velocidade', '4'], check=True)"
            )
            cmd = [py, "-c", script]
        elif cenario == "ris-live":
            rib_vivo = RAIZ / "produtor" / "linha_base_ao_vivo.json"
            ctx_cmd = [py, produtor, "--publicar-contexto", "--broker", self.broker,
                       "--catalogo-asn", str(CATALOGO_ASN)]
            if rib_vivo.exists():
                ctx_cmd += ["--linha-base-json", str(rib_vivo)]
            subprocess.run(ctx_cmd, check=True)
            cmd = [py, produtor, "--broker", self.broker, "--live"]
        else:
            raise ValueError(f"cenario desconhecido: {cenario}")

        with self._trava:
            self._proc = subprocess.Popen(
                cmd, cwd=str(RAIZ), stdout=subprocess.DEVNULL, stderr=subprocess.PIPE
            )
            self._cenario_ativo = cenario
            self._iniciado_em = time.time()
            return {"ok": True, "cenario": cenario, "velocidade": velocidade}


def criar_app(
    iniciar_consumidor: bool = True,
    broker: str = BROKER_PADRAO,
    grupo: str = "painel-web",
    do_inicio: bool = False,
) -> FastAPI:
    catalogo = _carregar_catalogo()
    trava = threading.Lock()
    estado_box = {"estado": criar_estado(catalogo)}
    # Janela deslizante de 5 segundos de timestamps de parede para medir eventos/s na UI
    pulsos: deque[float] = deque()
    clientes_sse: set[asyncio.Queue] = set()
    loop_holder: dict = {"loop": None}
    parar_thread = threading.Event()
    cenarios = GerenciadorCenarios(broker)

    def _vazao_atual() -> float:
        agora = time.monotonic()
        while pulsos and agora - pulsos[0] > 5.0:
            pulsos.popleft()
        return round(len(pulsos) / 5.0, 1)

    def _notificar_sse(evento: dict) -> None:
        loop = loop_holder["loop"]
        if loop is None or not clientes_sse:
            return
        for fila in list(clientes_sse):
            def _enfileirar(q=fila, ev=evento):
                if q.full():
                    try:
                        q.get_nowait()
                    except asyncio.QueueEmpty:
                        pass
                try:
                    q.put_nowait(ev)
                except asyncio.QueueFull:
                    pass
            loop.call_soon_threadsafe(_enfileirar)

    def _consumir_kafka() -> None:
        from confluent_kafka import Consumer

        consumidor = Consumer({
            "bootstrap.servers": broker,
            "group.id": grupo,
            "auto.offset.reset": "earliest" if do_inicio else "latest",
        })
        consumidor.subscribe(TOPICOS)
        ultimo_push_update = 0.0
        try:
            while not parar_thread.is_set():
                msg = consumidor.poll(0.25)
                if msg is None:
                    continue
                if msg.error() is not None:
                    print(f"erro no consumo web: {msg.error()}", file=sys.stderr)
                    continue
                try:
                    payload = json.loads(msg.value())
                except ValueError:
                    continue
                topico = msg.topic()
                with trava:
                    res = aplicar_evento(estado_box["estado"], topico, payload)
                    pulsos.append(time.monotonic())
                if res is None:
                    continue
                if topico == "bgp.derivados" and payload.get("tipo") in DERIVADOS_CONHECIDOS:
                    print(_notificar_derivado(payload), file=sys.stderr, flush=True)
                    _notificar_sse({"tipo": "atualizacao", "motivo": "derivado", "detalhe": res})
                elif topico == "bgp.alertas":
                    agora = time.monotonic()
                    if agora - ultimo_push_update >= 0.15:
                        ultimo_push_update = agora
                        _notificar_sse({"tipo": "atualizacao", "motivo": "alerta", "detalhe": res})
                else:
                    agora = time.monotonic()
                    if agora - ultimo_push_update >= 0.4:
                        ultimo_push_update = agora
                        _notificar_sse({"tipo": "atualizacao", "motivo": "update"})
        finally:
            consumidor.close()

    thread_kafka: list[threading.Thread] = []

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        loop_holder["loop"] = asyncio.get_running_loop()
        if iniciar_consumidor:
            t = threading.Thread(target=_consumir_kafka, daemon=True)
            t.start()
            thread_kafka.append(t)
        yield
        parar_thread.set()
        cenarios.parar()
        if thread_kafka:
            thread_kafka[0].join(timeout=3)

    app = FastAPI(title="Monitoramento BGP — CEP & Álgebra de Allen", lifespan=lifespan)
    app.add_middleware(
        CORSMiddleware,
        allow_origins=["*"],
        allow_methods=["*"],
        allow_headers=["*"],
    )

    def _snapshot() -> dict:
        with trava:
            snap = resumo_publico(estado_box["estado"])
            snap["eventos_por_segundo"] = _vazao_atual()
        snap["cenario"] = cenarios.status()
        return snap

    @app.get("/api/estado")
    def api_estado():
        return _snapshot()

    @app.get("/api/allen")
    def api_allen():
        with trava:
            return list(estado_box["estado"]["episodios_allen"])

    @app.get("/api/prefixos/{prefixo:path}")
    def api_prefixo(prefixo: str):
        with trava:
            det = detalhe_prefixo(estado_box["estado"], prefixo)
        if det is None:
            raise HTTPException(status_code=404, detail="prefixo nao encontrado")
        return det

    @app.post("/api/estado/limpar")
    def api_limpar():
        with trava:
            estado_box["estado"] = criar_estado(catalogo)
            pulsos.clear()
        _notificar_sse({"tipo": "atualizacao", "motivo": "limpar"})
        return {"ok": True}

    @app.post("/api/cenarios/{cenario}")
    def api_iniciar_cenario(cenario: str, velocidade: float = Query(default=240.0, ge=0.0)):
        try:
            res = cenarios.iniciar(cenario, velocidade=velocidade)
        except ValueError as e:
            raise HTTPException(status_code=400, detail=str(e))
        except subprocess.CalledProcessError as e:
            raise HTTPException(status_code=500, detail=f"erro ao preparar cenario: {e}")
        _notificar_sse({"tipo": "atualizacao", "motivo": "cenario"})
        return res

    @app.post("/api/cenarios/parar")
    def api_parar_cenario():
        cenarios.parar()
        _notificar_sse({"tipo": "atualizacao", "motivo": "parar"})
        return {"ok": True}

    @app.get("/api/stream")
    async def api_stream():
        fila: asyncio.Queue = asyncio.Queue(maxsize=32)
        clientes_sse.add(fila)

        async def gerador():
            try:
                yield f"data: {json.dumps(_snapshot(), ensure_ascii=False)}\n\n"
                while True:
                    try:
                        await asyncio.wait_for(fila.get(), timeout=2.0)
                    except asyncio.TimeoutError:
                        pass
                    yield f"data: {json.dumps(_snapshot(), ensure_ascii=False)}\n\n"
            finally:
                clientes_sse.discard(fila)

        return StreamingResponse(
            gerador(),
            media_type="text/event-stream",
            headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
        )

    if DIST_FRONTEND.exists():
        assets = DIST_FRONTEND / "assets"
        if assets.exists():
            app.mount("/assets", StaticFiles(directory=str(assets)), name="assets")

        @app.get("/")
        def spa_index():
            return FileResponse(str(DIST_FRONTEND / "index.html"))

    return app


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__,
                                formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--porta", type=int, default=8000)
    p.add_argument("--host", default="0.0.0.0")
    p.add_argument("--broker", default=BROKER_PADRAO)
    p.add_argument("--grupo", default="painel-web")
    p.add_argument("--do-inicio", action="store_true")
    args = p.parse_args(argv)

    import uvicorn

    app = criar_app(
        iniciar_consumidor=True,
        broker=args.broker,
        grupo=args.grupo,
        do_inicio=args.do_inicio,
    )
    print(f"servidor web em http://localhost:{args.porta} — {', '.join(TOPICOS)}",
          file=sys.stderr, flush=True)
    uvicorn.run(app, host=args.host, port=args.porta, log_level="warning")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
