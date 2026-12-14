import { GitFork } from "lucide-react";
import type { DetalhePrefixo, NoGrafo } from "../tipos";

interface Props {
  detalhe: DetalhePrefixo | null;
}

const COR_NO: Record<NoGrafo["tipo"], string> = {
  coletor: "var(--accent)",
  transito: "var(--transito)",
  legitimo: "var(--ok)",
  suspeito: "var(--critica)",
  origem: "var(--media)",
};

export function GrafoRoteamento({ detalhe }: Props) {
  if (!detalhe || detalhe.grafo.nos.length === 0) {
    return (
      <section className="card">
        <div className="card-cabecalho">
          <h2 className="card-titulo">
            <GitFork size={17} color="var(--accent)" />
            Grafo de Disputa AS_PATH
          </h2>
          <span className="card-meta">Selecione um prefixo para inspecionar os caminhos</span>
        </div>
        <div className="vazio">
          Clique em um prefixo na tabela ou na linha do tempo de Allen para visualizar os caminhos{" "}
          <code>AS_PATH</code> (coletores → operadoras de trânsito → AS de origem).
        </div>
      </section>
    );
  }

  // Organiza em 3 camadas: 0 = Coletores, 1 = Transito (max 8), 2 = Origens
  const c0 = detalhe.grafo.nos.filter((n) => n.camada === 0).slice(0, 7);
  const c1 = detalhe.grafo.nos.filter((n) => n.camada === 1).slice(0, 8);
  const c2 = detalhe.grafo.nos.filter((n) => n.camada === 2).slice(0, 6);
  const camadas = [c0, c1, c2];
  const visiveis = new Set([...c0, ...c1, ...c2].map((n) => n.id));

  const W = 720;
  const H = 310;
  const xCamada = [95, 360, 610];
  const pos: Record<string, [number, number]> = {};

  camadas.forEach((nos, ci) => {
    const passo = H / (nos.length + 1);
    nos.forEach((n, i) => {
      pos[n.id] = [xCamada[ci], passo * (i + 1)];
    });
  });

  const arestas = detalhe.grafo.arestas.filter(
    (a) => visiveis.has(a.origem) && visiveis.has(a.destino),
  );

  return (
    <section className="card">
      <div className="card-cabecalho">
        <h2 className="card-titulo">
          <GitFork size={17} color="var(--accent)" />
          Grafo AS_PATH · <span className="mono">{detalhe.prefixo}</span>
        </h2>
        <span className="card-meta">
          {detalhe.nome_as_legitimo ? `Legítimo: ${detalhe.nome_as_legitimo}` : ""}
          {detalhe.nome_as_suspeito ? ` · Suspeito: ${detalhe.nome_as_suspeito}` : ""}
        </span>
      </div>

      <svg
        className="grafo-svg"
        viewBox={`0 0 ${W} ${H}`}
        role="img"
        aria-label={`Grafo de roteamento BGP para ${detalhe.prefixo}`}
      >
        {/* Cabecalhos das 3 colunas */}
        <text x={xCamada[0]} y={18} textAnchor="middle" fontSize="10.5" fill="var(--muted)" fontWeight={700}>
          COLETORES
        </text>
        <text x={xCamada[1]} y={18} textAnchor="middle" fontSize="10.5" fill="var(--muted)" fontWeight={700}>
          TRÂNSITO INTERMEDIÁRIO
        </text>
        <text x={xCamada[2]} y={18} textAnchor="middle" fontSize="10.5" fill="var(--muted)" fontWeight={700}>
          AS DE ORIGEM
        </text>

        {/* Arestas */}
        {arestas.map((a, idx) => {
          const [x1, y1] = pos[a.origem];
          const [x2, y2] = pos[a.destino];
          const cor =
            a.papel === "suspeito"
              ? "var(--critica)"
              : a.papel === "legitimo"
                ? "var(--ok)"
                : "var(--muted)";
          const mx = (x1 + x2) / 2;
          return (
            <path
              key={`${a.origem}-${a.destino}-${a.papel}-${idx}`}
              d={`M ${x1} ${y1} C ${mx} ${y1}, ${mx} ${y2}, ${x2} ${y2}`}
              fill="none"
              stroke={cor}
              strokeWidth={a.papel === "neutro" ? 1.4 : 2.4}
              strokeOpacity={a.papel === "neutro" ? 0.45 : 0.85}
            />
          );
        })}

        {/* Nos */}
        {[...c0, ...c1, ...c2].map((n) => {
          const [x, y] = pos[n.id];
          const cor = COR_NO[n.tipo];
          const textoCurto = n.label.length > 24 ? n.label.slice(0, 23) + "…" : n.label;
          return (
            <g key={n.id}>
              <rect
                x={x - 78}
                y={y - 13}
                width={156}
                height={26}
                rx={6}
                fill="var(--bg-card)"
                stroke={cor}
                strokeWidth={n.tipo === "suspeito" || n.tipo === "legitimo" ? 2 : 1.2}
              />
              <text
                x={x}
                y={y + 3.5}
                textAnchor="middle"
                fontSize="10"
                fontWeight={600}
                fill="var(--text)"
              >
                {textoCurto}
              </text>
              <title>{`${n.id}: ${n.label} (${n.tipo})`}</title>
            </g>
          );
        })}
      </svg>

      <div className="legenda-inline">
        <span className="legenda-dot">
          <i style={{ background: "var(--ok)" }} /> Rota legítima (RIB)
        </span>
        <span className="legenda-dot">
          <i style={{ background: "var(--critica)" }} /> Desvio / Sequestro
        </span>
        <span className="legenda-dot">
          <i style={{ background: "var(--transito)" }} /> AS de trânsito (enriquecido via GlobalKTable)
        </span>
      </div>
    </section>
  );
}
