import { Clock } from "lucide-react";
import type { BarraIntervalo, EpisodioAllen } from "../tipos";

interface Props {
  episodios: EpisodioAllen[];
  prefixoSelecionado: string | null;
  onSelecionarPrefixo: (prefixo: string) => void;
}

const COR_PAPEL: Record<BarraIntervalo["papel"], string> = {
  ataque: "var(--critica)",
  defesa: "var(--ok)",
  hunting: "var(--alta)",
  queda: "var(--muted)",
  transito: "var(--transito)",
};

function formatarHoraUtc(epochSec: number): string {
  if (!Number.isFinite(epochSec) || epochSec <= 0) return "—";
  const d = new Date(epochSec * 1000);
  return d.toISOString().slice(11, 19) + "Z";
}

function formatarDuracao(inicio: number, fim: number): string {
  const s = Math.max(0, Math.round(fim - inicio));
  if (s === 0) return "pontual";
  if (s < 60) return `${s}s`;
  const m = Math.floor(s / 60);
  const r = s % 60;
  if (m < 60) return r ? `${m}m ${r}s` : `${m}m`;
  const h = Math.floor(m / 60);
  return `${h}h ${m % 60}m`;
}

function explicarRelacao(rel: string): string {
  switch (rel) {
    case "OVERLAPS":
      return "A inicia antes de B, sobrepõe-se e encerra antes do fim de B";
    case "OVERLAPPED_BY":
      return "B inicia antes de A, sobrepõe-se e encerra antes do fim de A";
    case "CONTAINS":
      return "B ocorre integralmente durante o intervalo de A";
    case "DURING":
      return "A ocorre integralmente durante o intervalo de B";
    case "MEETS":
      return "A encerra imediatamente onde B inicia (lacuna ≤ 30s)";
    case "BEFORE":
      return "A encerra estritamente antes do início de B";
    case "FINISHED_BY":
      return "B inicia após A e ambos terminam no mesmo instante";
    case "EQUALS":
      return "Intervalos coincidem no início e no fim (rajada simultânea)";
    default:
      return `Relação de Allen: ${rel}`;
  }
}

export function LinhaTempoAllen({
  episodios,
  prefixoSelecionado,
  onSelecionarPrefixo,
}: Props) {
  return (
    <section className="card">
      <div className="card-cabecalho">
        <h2 className="card-titulo">
          <Clock size={17} color="var(--accent)" />
          Linha do Tempo CEP · Álgebra de Intervalos de Allen
        </h2>
        <span className="card-meta">
          {episodios.length} episódio{episodios.length === 1 ? "" : "s"} inferido
          {episodios.length === 1 ? "" : "s"} pelo Kafka Streams
        </span>
      </div>

      {episodios.length === 0 ? (
        <div className="vazio">
          Aguardando situações compostas com intervalos de Allen (<strong>D3</strong>,{" "}
          <strong>D4</strong> ou <strong>D5</strong>). Clique em{" "}
          <strong>YouTube 2008</strong> ou <strong>Hunting &amp; Trânsito</strong> acima para
          visualizar os intervalos em tempo real.
        </div>
      ) : (
        <div className="lista-allen">
          {episodios.map((ep) => {
            const todosTempos = ep.barras.flatMap((b) => [b.inicio, b.fim]);
            const tMin = Math.min(...todosTempos);
            const tMax = Math.max(...todosTempos);
            const span = Math.max(tMax - tMin, 1);
            const larguraBarra = 520;
            const margemEsq = 8;
            const alturaLinha = 34;
            const alturaTotal = ep.barras.length * alturaLinha + 24;

            return (
              <article
                key={ep.id}
                className={`episodio-allen ${
                  prefixoSelecionado === ep.prefixo ? "selecionado" : ""
                }`}
                onClick={() => onSelecionarPrefixo(ep.prefixo)}
              >
                <div className="episodio-topo">
                  <div style={{ display: "flex", alignItems: "center", gap: 8, flexWrap: "wrap" }}>
                    <span
                      className={`badge ${
                        ep.codigo === "D3"
                          ? "badge-ok"
                          : ep.codigo === "D4"
                            ? "badge-alta"
                            : "badge-transito"
                      }`}
                    >
                      {ep.codigo}
                    </span>
                    <span className="episodio-titulo">{ep.titulo}</span>
                  </div>
                  <span
                    className="badge badge-allen"
                    title={explicarRelacao(ep.relacao_allen)}
                  >
                    ALLEN: {ep.relacao_allen}
                  </span>
                </div>

                <p className="episodio-resumo">
                  {ep.resumo} — <em>{explicarRelacao(ep.relacao_allen)}.</em>
                </p>

                <svg
                  className="gantt-svg"
                  viewBox={`0 0 ${larguraBarra + 16} ${alturaTotal}`}
                  role="img"
                  aria-label={`Diagrama de intervalos de Allen: ${ep.titulo}`}
                >
                  {/* Linhas guia verticais */}
                  <line
                    x1={margemEsq}
                    y1={4}
                    x2={margemEsq}
                    y2={alturaTotal - 18}
                    stroke="var(--border)"
                    strokeDasharray="3 3"
                  />
                  <line
                    x1={margemEsq + larguraBarra}
                    y1={4}
                    x2={margemEsq + larguraBarra}
                    y2={alturaTotal - 18}
                    stroke="var(--border)"
                    strokeDasharray="3 3"
                  />

                  {ep.barras.map((b, i) => {
                    const y = 6 + i * alturaLinha;
                    const x1 = margemEsq + ((b.inicio - tMin) / span) * larguraBarra;
                    const x2 = margemEsq + ((b.fim - tMin) / span) * larguraBarra;
                    const w = Math.max(x2 - x1, 8);
                    const cor = COR_PAPEL[b.papel] || "var(--accent)";

                    return (
                      <g key={`${ep.id}-${i}`}>
                        <text
                          x={margemEsq}
                          y={y + 9}
                          fill="var(--text)"
                          fontSize="10.5"
                          fontWeight={600}
                        >
                          {b.rotulo}
                        </text>
                        <text
                          x={margemEsq + larguraBarra}
                          y={y + 9}
                          fill="var(--muted)"
                          fontSize="9.5"
                          textAnchor="end"
                          fontFamily="var(--mono)"
                        >
                          [{formatarHoraUtc(b.inicio)} → {formatarHoraUtc(b.fim)}] ·{" "}
                          {formatarDuracao(b.inicio, b.fim)}
                        </text>
                        <rect
                          x={margemEsq}
                          y={y + 13}
                          width={larguraBarra}
                          height={12}
                          rx={4}
                          fill="color-mix(in srgb, var(--border) 45%, transparent)"
                        />
                        <rect
                          x={Math.min(x1, margemEsq + larguraBarra - 8)}
                          y={y + 13}
                          width={Math.min(w, margemEsq + larguraBarra - Math.min(x1, margemEsq + larguraBarra - 8))}
                          height={12}
                          rx={4}
                          fill={cor}
                        />
                      </g>
                    );
                  })}

                  {/* Eixo de tempo inferior */}
                  <text
                    x={margemEsq}
                    y={alturaTotal - 4}
                    fill="var(--muted)"
                    fontSize="9.5"
                    fontFamily="var(--mono)"
                  >
                    {formatarHoraUtc(tMin)}
                  </text>
                  <text
                    x={margemEsq + larguraBarra / 2}
                    y={alturaTotal - 4}
                    fill="var(--muted)"
                    fontSize="9.5"
                    textAnchor="middle"
                    fontFamily="var(--mono)"
                  >
                    janela total: {formatarDuracao(tMin, tMax)}
                  </text>
                  <text
                    x={margemEsq + larguraBarra}
                    y={alturaTotal - 4}
                    fill="var(--muted)"
                    fontSize="9.5"
                    textAnchor="end"
                    fontFamily="var(--mono)"
                  >
                    {formatarHoraUtc(tMax)}
                  </text>
                </svg>
              </article>
            );
          })}
        </div>
      )}
    </section>
  );
}
