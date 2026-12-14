import { Bell } from "lucide-react";
import type { ItemFeed } from "../tipos";

interface Props {
  itens: ItemFeed[];
  onSelecionarPrefixo: (prefixo: string) => void;
}

function hora(ts: number): string {
  if (!Number.isFinite(ts) || ts <= 0) return "—";
  return new Date(ts * 1000).toISOString().slice(11, 19) + "Z";
}

export function FeedSituacoes({ itens, onSelecionarPrefixo }: Props) {
  return (
    <section className="card">
      <div className="card-cabecalho">
        <h2 className="card-titulo">
          <Bell size={17} color="var(--accent)" />
          Feed de Ações &amp; Eventos Derivados
        </h2>
        <span className="card-meta">bgp.derivados · tempo real</span>
      </div>

      {itens.length === 0 ? (
        <div className="vazio">Nenhum evento derivado publicado ainda em bgp.derivados.</div>
      ) : (
        <div className="feed-lista">
          {itens.map((it) => (
            <div
              key={it.id}
              className={`feed-item ${it.severidade}`}
              onClick={() => onSelecionarPrefixo(it.prefixo)}
            >
              <div className="feed-topo">
                <div style={{ display: "flex", alignItems: "center", gap: 6, flexWrap: "wrap" }}>
                  <span
                    className={`badge ${
                      it.severidade === "critica"
                        ? "badge-critica"
                        : it.severidade === "alta"
                          ? "badge-alta"
                          : "badge-media"
                    }`}
                  >
                    {it.codigo}
                  </span>
                  <strong style={{ fontSize: 12.5 }}>{it.titulo}</strong>
                </div>
                <div style={{ display: "flex", alignItems: "center", gap: 6 }}>
                  {it.relacao_allen && (
                    <span className="badge badge-allen">{it.relacao_allen}</span>
                  )}
                  <span className="mono" style={{ fontSize: 11, color: "var(--muted)" }}>
                    {hora(it.timestamp)}
                  </span>
                </div>
              </div>
              <p className="feed-desc">{it.descricao}</p>
            </div>
          ))}
        </div>
      )}
    </section>
  );
}
