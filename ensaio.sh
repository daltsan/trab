#!/usr/bin/env bash
# Ensaio ponta a ponta (Etapa 2): sobe Kafka, publica topicos compactados
# (bgp.rib e bgp.asn), inicia detector, derivador Kafka Streams (D1-D5 + Allen)
# e a aplicacao Web (FastAPI + React/Vite).
#
#   ./ensaio.sh              caso completo YouTube 2008 (18:45-21:15 UTC)
#   ./ensaio.sh --ao-vivo    RIS Live contra a linha de base do LACNIC IPv6
#   PORTA=9000 ./ensaio.sh   escolhe porta explicita para o servidor Web
#
# Ctrl-C derruba tudo o que o script subiu (o broker fica de pe).
set -euo pipefail
cd "$(dirname "$0")"

PORTA_EXPLICITA=${PORTA:-}
PORTA=${PORTA:-8000}
PY=.venv/bin/python
FIXTURE=testes/dados/hijack_youtube_completo.jsonl
CATALOGO_ASN=produtor/catalogo_asn.json
AO_VIVO=${1:-}

if [ "$AO_VIVO" = "--ao-vivo" ]; then
    BASE=produtor/linha_base_ao_vivo.json
    ALVO=S1
else
    BASE=produtor/linha_base.json
    ALVO=allen
fi

# Escolhe uma porta livre se a padrao 8000 estiver ocupada por outro servico
porta_livre() {
    $PY - "$1" <<'EOF'
import socket, sys
s = socket.socket()
try:
    s.bind(("0.0.0.0", int(sys.argv[1])))
    sys.exit(0)
except OSError:
    sys.exit(1)
finally:
    s.close()
EOF
}

if ! porta_livre "$PORTA"; then
    if [ -n "$PORTA_EXPLICITA" ]; then
        echo "ERRO: porta $PORTA ja esta em uso. Libere-a ou escolha outra com PORTA=8001 ./ensaio.sh" >&2
        exit 1
    fi
    ORIG="$PORTA"
    while ! porta_livre "$PORTA"; do
        PORTA=$((PORTA + 1))
    done
    echo "   aviso: porta $ORIG ocupada por outro processo — usando porta $PORTA"
fi

MARCA=$$
APP_ID_STREAMS="bgp-derivador-ensaio-$MARCA"
LOGS=$(mktemp -d /tmp/ensaio-bgp.XXXXXX)
PIDS=()

limpar() {
    trap - EXIT INT TERM
    echo
    echo "== derrubando (logs em $LOGS)"
    for pid in "${PIDS[@]:-}"; do kill -- "-$pid" 2>/dev/null || true; done
    wait 2>/dev/null || true
    rm -rf "/tmp/kafka-streams/$APP_ID_STREAMS" 2>/dev/null || true
}
trap limpar EXIT INT TERM

iniciar() {
    local nome=$1; shift
    setsid "$@" >"$LOGS/$nome.log" 2>&1 &
    PIDS+=($!)
    echo "   $nome (pid $!) -> $LOGS/$nome.log"
}

esperar_log() {
    local fim=$((SECONDS + $1))
    local arquivo=$2
    local padrao=$3
    local pid=${4:-}
    while ((SECONDS < fim)); do
        grep -qs -- "$padrao" "$arquivo" && return 0
        if [ -n "$pid" ] && ! kill -0 "$pid" 2>/dev/null; then
            return 2
        fi
        sleep 0.5
    done
    return 1
}

esperar_web() {
    local fim=$((SECONDS + $1))
    local pid=$2
    while ((SECONDS < fim)); do
        if ! kill -0 "$pid" 2>/dev/null; then
            return 2
        fi
        if $PY - "$PORTA" <<'EOF' >/dev/null 2>&1
import json, sys, urllib.request
with urllib.request.urlopen(f"http://127.0.0.1:{sys.argv[1]}/api/estado", timeout=2) as r:
    d = json.loads(r.read())
    assert "episodios_allen" in d
EOF
        then
            return 0
        fi
        sleep 0.5
    done
    return 1
}

echo "== 1/7 broker e topicos"
docker compose up -d >/dev/null
until docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh \
        --bootstrap-server localhost:9092 --list >/dev/null 2>&1; do sleep 1; done
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server localhost:9092 --create --if-not-exists \
    --replication-factor 1 --partitions 1 --topic bgp.rib --config cleanup.policy=compact >/dev/null
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server localhost:9092 --create --if-not-exists \
    --replication-factor 1 --partitions 1 --topic bgp.asn --config cleanup.policy=compact >/dev/null
echo "   kafka pronto em localhost:9092 (bgp.updates, bgp.alertas, bgp.derivados, bgp.rib, bgp.asn)"

echo "== 2/7 linha de base e contexto compactado (bgp.rib + bgp.asn)"
if [ "$AO_VIVO" = "--ao-vivo" ]; then
    [ -f "$BASE" ] || { echo "falta $BASE (veja o README)"; exit 1; }
    echo "   $(grep -c '":' "$BASE") prefixos em $BASE"
else
    $PY produtor/produtor.py --linha-base testes/dados/rib_youtube.jsonl --saida "$BASE"
fi
$PY produtor/produtor.py --publicar-contexto --linha-base-json "$BASE" --catalogo-asn "$CATALOGO_ASN"

echo "== 3/7 front-end Web (React + Vite)"
if [ ! -d web/frontend/dist ]; then
    npm --prefix web/frontend run build >/dev/null
fi
echo "   build pronto em web/frontend/dist"

echo "== 4/7 consumidores e Kafka Streams no ar"
iniciar detector $PY detector/detector.py --linha-base "$BASE" \
    --grupo "detector-ensaio-$MARCA"
iniciar web $PY web/backend/servidor.py --porta "$PORTA" --grupo "web-ensaio-$MARCA"
WEB_PID=${PIDS[${#PIDS[@]}-1]}
iniciar derivador bash -c "cd derivador && export JAVA_HOME=\$(dirname \$(dirname \$(readlink -f \$(which java)))) && export KAFKA_APP_ID='$APP_ID_STREAMS' && export KAFKA_OFFSET_RESET=latest && exec ./gradlew run --console=plain"
DERIV_PID=${PIDS[${#PIDS[@]}-1]}

if ! esperar_web 30 "$WEB_PID"; then
    echo "servidor web nao subiu na porta $PORTA — veja $LOGS/web.log:" >&2
    cat "$LOGS/web.log" >&2
    exit 1
fi
if ! esperar_log 300 "$LOGS/derivador.log" "-> RUNNING" "$DERIV_PID"; then
    echo "derivador nao atingiu estado RUNNING — veja $LOGS/derivador.log:" >&2
    tail -n 40 "$LOGS/derivador.log" >&2
    exit 1
fi
echo "   web (:$PORTA) e derivador Kafka Streams em estado RUNNING"

if [ "$AO_VIVO" = "--ao-vivo" ]; then
    echo "== 5/7 RIS Live em bgp.updates (fica no ar ate o Ctrl-C)"
    iniciar produtor $PY produtor/produtor.py --live
    echo "== 6/7 esperando o primeiro alerta chegar ao servidor Web"
else
    echo "== 5/7 replay completo do sequestro de 2008 (18:45-21:15 UTC)"
    iniciar produtor $PY produtor/produtor.py --arquivo "$FIXTURE" --velocidade 240
    echo "== 6/7 esperando D1 (sequestro_confirmado) e D3 (mitigacao_sequestro / Allen) no servidor Web"
fi

inicio=$SECONDS
if $PY - "$PORTA" "$ALVO" <<'FIM'
import json, sys, time, urllib.request
porta, alvo = sys.argv[1], sys.argv[2]
fim = time.monotonic() + (600 if alvo == "S1" else 180)
snap = {}
while time.monotonic() < fim:
    try:
        with urllib.request.urlopen(f"http://127.0.0.1:{porta}/api/estado", timeout=5) as r:
            snap = json.loads(r.read())
    except Exception:
        time.sleep(1)
        continue
    der = snap.get("contadores", {}).get("derivados", {})
    alt = snap.get("contadores", {}).get("alertas", {})
    if alvo == "allen":
        if der.get("sequestro_confirmado", 0) >= 1 and der.get("mitigacao_sequestro", 0) >= 1:
            eps = snap.get("episodios_allen", [])
            rels = sorted({e.get("relacao_allen") for e in eps})
            print(f"   D1={der.get('sequestro_confirmado')} D3={der.get('mitigacao_sequestro')} "
                  f"relacoes Allen={rels}")
            sys.exit(0)
    elif alt.get("S1", 0) >= 1 or sum(der.values()) >= 1:
        print(f"   alertas={alt} derivados={der}")
        sys.exit(0)
    time.sleep(1)
print(f"   timeout aguardando {alvo}; contadores={snap.get('contadores')}")
sys.exit(1)
FIM
then
    echo "   confirmado em $((SECONDS - inicio)) s"
else
    echo "   NAO chegou — veja $LOGS/derivador.log e bgp.derivados"
fi

echo "== 7/7 pronto"
echo "   Dashboard Web   http://localhost:$PORTA"
echo "   API / Estado    http://localhost:$PORTA/api/estado"
echo "   Stream SSE      http://localhost:$PORTA/api/stream"
echo "   Kafka UI        http://localhost:8080"
echo
echo "Ctrl-C encerra."
wait
