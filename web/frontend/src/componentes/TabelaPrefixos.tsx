import { useState } from "react";
import { Table } from "lucide-react";
import type { ResumoPrefixo } from "../tipos";

interface Props {
  prefixos: ResumoPrefixo[];
  prefixoSelecionado: string | null;
  onSelecionar: (prefixo: string) => void;
}

const ETIQUETA_DERIVADO: Record<string, { texto: string; classe: string }> = {
  sequestro_confirmado: { texto: "D1 SEQUESTRO", classe: "badge-critica" },
  rota_instavel: { texto: "D2 FLAPPING", classe: "badge-media" },
  mitigacao_sequestro: { texto: "D3 MITIGAÇÃO", classe: "badge-ok" },
  convergencia_path_hunting: { texto: "D4 HUNTING", classe: "badge-alta" },
  instabilidade_transito: { texto: "D5 TRÂNSITO", classe: "badge-transito" },
};

export function TabelaPrefixos({ prefixos, prefixoSelecionado, onSelecionar }: Props) {
  const [busca, setBusca] = useState("");
  const [filtro, setFiltro] = useState<"todos" | "cep" | "sequestros">("todos");

  const filtrados = prefixos.filter((p) => {
    if (filtro === "cep" && p.derivados.length === 0) return false;
    if (
      filtro === "sequestros" &&
      !p.derivados.includes("sequestro_confirmado") &&
      !p.derivados.includes("mitigacao_sequestro")
    ) {
      return false;
    }
    if (!busca.trim()) return true;
    const q = busca.toLowerCase();
    return (
      p.prefixo.toLowerCase().includes(q) ||
      (p.nome_as_suspeito ?? "").toLowerCase().includes(q) ||
      (p.nome_as_legitimo ?? "").toLowerCase().includes(q) ||
      String(p.as_suspeito ?? "").includes(q)
    );
  });

  return (
    <section className="card">
      <div className="card-cabecalho">
        <h2 className="card-titulo">
          <Table size={17} color="var(--accent)" />
          Prefixos Monitorados &amp; Situações
        </h2>
        <div className="filtros-tabela">
          <input
            type="search"
            className="campo-busca"
            placeholder="Filtrar prefixo ou operadora…"
            value={busca}
            onChange={(e) => setBusca(e.target.value)}
          />
          <select
            aria-label="Filtrar categoria"
            className="seletor"
            value={filtro}
            onChange={(e) => setFiltro(e.target.value as "todos" | "cep" | "sequestros")}
          >
            <option value="todos">Todos ({prefixos.length})</option>
            <option value="cep">Somente CEP (D1–D5)</option>
            <option value="sequestros">Sequestros / Mitigação</option>
          </select>
        </div>
      </div>

      {filtrados.length === 0 ? (
        <div className="vazio">Nenhum prefixo correspondente no momento.</div>
      ) : (
        <div className="tabela-wrap">
          <table className="tabela">
            <thead>
              <tr>
                <th>Prefixo</th>
                <th>Situações CEP (Kafka Streams)</th>
                <th>Alertas</th>
                <th>Coletores</th>
                <th>AS Suspeito</th>
                <th>AS Legítimo</th>
              </tr>
            </thead>
            <tbody>
              {filtrados.map((p) => {
                const selecionada = p.prefixo === prefixoSelecionado;
                const critica = p.severidade === "critica";
                return (
                  <tr
                    key={p.prefixo}
                    className={`${selecionada ? "selecionada" : ""} ${critica ? "linha-critica" : ""}`}
                    onClick={() => onSelecionar(p.prefixo)}
                  >
                    <td className="mono" style={{ fontWeight: 700 }}>
                      {p.prefixo}
                    </td>
                    <td>
                      <div style={{ display: "flex", gap: 4, flexWrap: "wrap" }}>
                        {p.derivados.map((d) => {
                          const meta = ETIQUETA_DERIVADO[d] ?? { texto: d, classe: "badge-allen" };
                          return (
                            <span key={d} className={`badge ${meta.classe}`}>
                              {meta.texto}
                            </span>
                          );
                        })}
                      </div>
                    </td>
                    <td className="mono">
                      {Object.entries(p.situacoes)
                        .sort(([a], [b]) => a.localeCompare(b))
                        .map(([s, n]) => `${s}×${n}`)
                        .join(" · ") || "—"}
                    </td>
                    <td className="mono">{p.coletores.length}</td>
                    <td>
                      {p.nome_as_suspeito ? (
                        <span>
                          {p.nome_as_suspeito}
                          {p.as_suspeito ? <small style={{ color: "var(--muted)" }}> ({p.as_suspeito})</small> : null}
                        </span>
                      ) : (
                        "—"
                      )}
                    </td>
                    <td>{p.nome_as_legitimo ?? "—"}</td>
                  </tr>
                );
              })}
            </tbody>
          </table>
        </div>
      )}
    </section>
  );
}
