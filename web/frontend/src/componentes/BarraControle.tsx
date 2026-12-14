import {
  Activity,
  Globe,
  Play,
  Radio,
  ShieldAlert,
  Square,
  Sun,
  Moon,
  Trash2,
} from "lucide-react";
import type { EstadoSnapshot } from "../tipos";

interface Props {
  estado: EstadoSnapshot;
  conectado: boolean;
  ocupado: boolean;
  velocidade: number;
  tema: "escuro" | "claro";
  onVelocidade: (v: number) => void;
  onCenario: (cenario: string) => void;
  onParar: () => void;
  onLimpar: () => void;
  onAlternarTema: () => void;
}

export function BarraControle({
  estado,
  conectado,
  ocupado,
  velocidade,
  tema,
  onVelocidade,
  onCenario,
  onParar,
  onLimpar,
  onAlternarTema,
}: Props) {
  const c = estado.contadores;
  const der = c.derivados;
  const ativo = estado.cenario.ativo;

  return (
    <header className="topo">
      <div className="topo-linha">
        <div className="marca-app">
          <ShieldAlert size={24} color="var(--accent)" />
          <div>
            <h1>Monitoramento BGP · CEP &amp; Álgebra de Allen</h1>
            <div className="marca-sub">
              Apache Kafka 4.3 · Kafka Streams (D1–D5) · GlobalKTable + KStream-KStream Join + Session/Sliding Windows
            </div>
          </div>
        </div>

        <div className="controles">
          <span className="status-sse" title="Conexão em tempo real via Server-Sent Events">
            <span className={`ponto ${conectado ? "vivo" : ""}`} />
            {conectado ? "SSE ao vivo" : "Reconectando…"} ·{" "}
            <strong className="mono">{estado.eventos_por_segundo}</strong> ev/s
          </span>

          <select
            aria-label="Velocidade do replay"
            className="seletor"
            value={velocidade}
            onChange={(e) => onVelocidade(Number(e.target.value))}
          >
            <option value={120}>Replay 120×</option>
            <option value={240}>Replay 240×</option>
            <option value={600}>Replay 600×</option>
            <option value={0}>Rajada instantânea</option>
          </select>

          <button
            type="button"
            className={`btn primario ${ativo === "youtube-2008" ? "ativo" : ""}`}
            disabled={ocupado}
            onClick={() => onCenario("youtube-2008")}
          >
            <Play size={14} /> YouTube 2008 (D1+D3)
          </button>

          <button
            type="button"
            className={`btn secundario ${ativo === "convergencia-transito" ? "ativo" : ""}`}
            disabled={ocupado}
            onClick={() => onCenario("convergencia-transito")}
          >
            <Activity size={14} /> Hunting &amp; Trânsito (D2+D4+D5)
          </button>

          <button
            type="button"
            className={`btn ${ativo === "ris-live" ? "ativo" : ""}`}
            disabled={ocupado}
            onClick={() => onCenario("ris-live")}
          >
            <Radio size={14} /> RIS Live
          </button>

          {estado.cenario.rodando && (
            <button type="button" className="btn" onClick={onParar}>
              <Square size={14} /> Parar
            </button>
          )}

          <button type="button" className="btn" onClick={onLimpar} title="Limpar estado visual">
            <Trash2 size={14} /> Limpar
          </button>

          <button
            type="button"
            className="btn"
            onClick={onAlternarTema}
            title="Alternar tema escuro / alto contraste para projetor"
          >
            {tema === "escuro" ? <Sun size={14} /> : <Moon size={14} />}
            {tema === "escuro" ? "Projetor" : "Escuro"}
          </button>
        </div>
      </div>

      <div className="kpis">
        <div className="kpi">
          <span className="kpi-rotulo">Eventos BGP</span>
          <span className="kpi-valor">{c.updates.toLocaleString("pt-BR")}</span>
          <span className="kpi-sub">
            {c.anuncios} anúncios · {c.retiradas} retiradas
          </span>
        </div>

        <div className="kpi accent">
          <span className="kpi-rotulo">Alertas Simples</span>
          <span className="kpi-valor">
            {(c.alertas.S1 + c.alertas.S2 + c.alertas.S3).toLocaleString("pt-BR")}
          </span>
          <span className="kpi-sub">
            S1={c.alertas.S1} · S2={c.alertas.S2} · S3={c.alertas.S3}
          </span>
        </div>

        <div className="kpi critica">
          <span className="kpi-rotulo">D1 · Sequestro</span>
          <span className="kpi-valor">{der.sequestro_confirmado ?? 0}</span>
          <span className="kpi-sub">SlidingWindows · ≥3 coletores</span>
        </div>

        <div className="kpi ok">
          <span className="kpi-rotulo">D3 · Mitigação</span>
          <span className="kpi-valor">{der.mitigacao_sequestro ?? 0}</span>
          <span className="kpi-sub">Join + Allen DURING / OVERLAPS</span>
        </div>

        <div className="kpi alta">
          <span className="kpi-rotulo">D4 · Path Hunting</span>
          <span className="kpi-valor">{der.convergencia_path_hunting ?? 0}</span>
          <span className="kpi-sub">SessionWindows + Allen MEETS</span>
        </div>

        <div className="kpi transito">
          <span className="kpi-rotulo">D5 · Trânsito</span>
          <span className="kpi-valor">{der.instabilidade_transito ?? 0}</span>
          <span className="kpi-sub">flatMap + Allen OVERLAPS</span>
        </div>

        <div className="kpi">
          <span className="kpi-rotulo">D2 · Flapping</span>
          <span className="kpi-valor">{der.rota_instavel ?? 0}</span>
          <span className="kpi-sub">
            <Globe size={10} style={{ verticalAlign: "middle" }} /> {estado.total_prefixos} prefixos
          </span>
        </div>
      </div>
    </header>
  );
}
