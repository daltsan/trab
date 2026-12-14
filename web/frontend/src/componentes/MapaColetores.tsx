import { Globe } from "lucide-react";
import type { ColetorGeo } from "../tipos";

interface Props {
  coletores: ColetorGeo[];
}

const LARGURA = 720;
const ALTURA = 340;

function projetar(lat: number, lon: number): [number, number] {
  const x = ((lon + 180) / 360) * LARGURA;
  const y = ((90 - lat) / 180) * ALTURA;
  return [x, y];
}

const COR_STATUS: Record<ColetorGeo["status"], string> = {
  sequestro: "var(--critica)",
  alerta: "var(--alta)",
  normal: "var(--ok)",
  ocioso: "var(--muted)",
};

export function MapaColetores({ coletores }: Props) {
  const ativos = coletores.filter((c) => c.total_eventos > 0);
  const emSequestro = coletores.filter(
    (c) => c.status === "sequestro" || c.status === "alerta",
  );

  return (
    <section className="card">
      <div className="card-cabecalho">
        <h2 className="card-titulo">
          <Globe size={17} color="var(--accent)" />
          Mapa Global de Coletores BGP (RIPE RIS &amp; RouteViews)
        </h2>
        <span className="card-meta">
          {ativos.length} ativos · <strong>{emSequestro.length}</strong> com desvio
        </span>
      </div>

      <svg
        className="mapa-svg"
        viewBox={`0 0 ${LARGURA} ${ALTURA}`}
        role="img"
        aria-label="Mapa mundial dos coletores BGP"
      >
        {/* Grade geografica sutil */}
        {[-60, -30, 0, 30, 60].map((lat) => {
          const [, y] = projetar(lat, 0);
          return (
            <line
              key={`lat-${lat}`}
              x1={0}
              y1={y}
              x2={LARGURA}
              y2={y}
              stroke="var(--border)"
              strokeOpacity={lat === 0 ? 0.55 : 0.28}
              strokeDasharray={lat === 0 ? undefined : "3 4"}
            />
          );
        })}
        {[-120, -60, 0, 60, 120].map((lon) => {
          const [x] = projetar(0, lon);
          return (
            <line
              key={`lon-${lon}`}
              x1={x}
              y1={0}
              x2={x}
              y2={ALTURA}
              stroke="var(--border)"
              strokeOpacity={0.28}
              strokeDasharray="3 4"
            />
          );
        })}

        {/* Silhuetas vetoriais leves dos continentes (100% offline) */}
        <g fill="color-mix(in srgb, var(--border) 62%, var(--bg))" stroke="var(--border)" strokeWidth="0.8">
          {/* America do Norte */}
          <path d="M52,58 L138,44 L208,66 L220,104 L182,132 L162,158 L138,154 L112,126 L78,108 Z" />
          {/* America do Sul */}
          <path d="M188,162 L238,170 L272,202 L254,256 L224,306 L206,300 L204,248 L184,200 Z" />
          {/* Europa */}
          <path d="M332,56 L396,46 L422,74 L406,102 L364,108 L334,94 Z" />
          {/* Africa */}
          <path d="M336,118 L402,118 L434,158 L420,238 L388,266 L364,232 L344,186 L326,150 Z" />
          {/* Asia */}
          <path d="M412,50 L578,46 L628,88 L602,148 L554,166 L508,152 L456,144 L424,116 Z" />
          {/* Oceania */}
          <path d="M582,216 L648,214 L662,256 L624,274 L584,254 Z" />
        </g>

        {/* Pontos dos coletores */}
        {coletores.map((c) => {
          const [x, y] = projetar(c.lat, c.lon);
          const cor = COR_STATUS[c.status];
          const destaque = c.status === "sequestro" || c.status === "alerta";
          const raio = destaque ? 6 : c.status === "normal" ? 4.5 : 3;

          return (
            <g key={c.id}>
              {destaque && (
                <circle
                  cx={x}
                  cy={y}
                  r={12}
                  fill={cor}
                  fillOpacity={0.22}
                  stroke={cor}
                  strokeWidth={1.2}
                />
              )}
              <circle cx={x} cy={y} r={raio} fill={cor} stroke="var(--bg-card)" strokeWidth={1.2}>
                <title>
                  {c.id} · {c.cidade} ({c.pais}) [{c.projeto}] — {c.total_eventos} eventos
                  {c.alertas_sequestro > 0 ? `, ${c.alertas_sequestro} alertas S1/S2` : ""}
                </title>
              </circle>
              {(destaque || c.pais === "BR") && (
                <text
                  x={x + 8}
                  y={y + 3}
                  fontSize="9.5"
                  fontWeight={destaque ? 700 : 500}
                  fill={destaque ? "var(--text)" : "var(--muted)"}
                  fontFamily="var(--mono)"
                >
                  {c.id}
                </text>
              )}
            </g>
          );
        })}
      </svg>

      <div className="legenda-inline">
        <span className="legenda-dot">
          <i style={{ background: "var(--critica)" }} /> Sequestro confirmado (D1)
        </span>
        <span className="legenda-dot">
          <i style={{ background: "var(--alta)" }} /> Alerta S1/S2 isolado
        </span>
        <span className="legenda-dot">
          <i style={{ background: "var(--ok)" }} /> Tráfego normal
        </span>
        <span className="legenda-dot">
          <i style={{ background: "var(--muted)" }} /> Aguardando eventos
        </span>
      </div>
    </section>
  );
}
