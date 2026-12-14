import { useEffect, useState } from "react";
import { BarraControle } from "./componentes/BarraControle";
import { FeedSituacoes } from "./componentes/FeedSituacoes";
import { GrafoRoteamento } from "./componentes/GrafoRoteamento";
import { LinhaTempoAllen } from "./componentes/LinhaTempoAllen";
import { MapaColetores } from "./componentes/MapaColetores";
import { TabelaPrefixos } from "./componentes/TabelaPrefixos";
import type { DetalhePrefixo, EstadoSnapshot } from "./tipos";

const ESTADO_INICIAL: EstadoSnapshot = {
  contadores: {
    updates: 0,
    anuncios: 0,
    retiradas: 0,
    alertas: { S1: 0, S2: 0, S3: 0 },
    derivados: {
      sequestro_confirmado: 0,
      rota_instavel: 0,
      mitigacao_sequestro: 0,
      convergencia_path_hunting: 0,
      instabilidade_transito: 0,
    },
  },
  total_prefixos: 0,
  ultimo_ts: null,
  eventos_por_segundo: 0,
  cenario: { ativo: null, rodando: false, iniciado_em: null },
  prefixos: [],
  episodios_allen: [],
  feed_situacoes: [],
  coletores: [],
};

export function App() {
  const [estado, setEstado] = useState<EstadoSnapshot>(ESTADO_INICIAL);
  const [conectado, setConectado] = useState(false);
  const [ocupado, setOcupado] = useState(false);
  const [velocidade, setVelocidade] = useState(240);
  const [tema, setTema] = useState<"escuro" | "claro">("escuro");
  const [prefixoSelecionado, setPrefixoSelecionado] = useState<string | null>(null);
  const [detalhe, setDetalhe] = useState<DetalhePrefixo | null>(null);

  useEffect(() => {
    document.documentElement.dataset.tema = tema === "claro" ? "claro" : "";
  }, [tema]);

  // Conexao SSE em tempo real com fallback inicial via REST
  useEffect(() => {
    let ativo = true;
    fetch("/api/estado")
      .then((r) => (r.ok ? r.json() : null))
      .then((dados: EstadoSnapshot | null) => {
        if (ativo && dados) setEstado(dados);
      })
      .catch(() => {});

    const sse = new EventSource("/api/stream");
    sse.onopen = () => {
      if (ativo) setConectado(true);
    };
    sse.onmessage = (ev) => {
      if (!ativo) return;
      try {
        const snap = JSON.parse(ev.data) as EstadoSnapshot;
        setEstado(snap);
        setConectado(true);
      } catch {
        // ignora frame malformado
      }
    };
    sse.onerror = () => {
      if (ativo) setConectado(false);
    };
    return () => {
      ativo = false;
      sse.close();
    };
  }, []);

  // Auto-seleciona o prefixo mais relevante assim que dados chegam
  useEffect(() => {
    if (!prefixoSelecionado && estado.prefixos.length > 0) {
      const destaque =
        estado.prefixos.find((p) => p.qtd_rotas > 0 && p.derivados.length > 0) ??
        estado.prefixos.find((p) => p.qtd_rotas > 0) ??
        estado.prefixos[0];
      if (destaque) setPrefixoSelecionado(destaque.prefixo);
    }
  }, [estado.prefixos, prefixoSelecionado]);

  // Atualiza grafo AS_PATH do prefixo selecionado
  useEffect(() => {
    if (!prefixoSelecionado) {
      setDetalhe(null);
      return;
    }
    let cancelado = false;
    fetch(`/api/prefixos/${encodeURI(prefixoSelecionado)}`)
      .then((r) => (r.ok ? r.json() : null))
      .then((d: DetalhePrefixo | null) => {
        if (!cancelado) setDetalhe(d);
      })
      .catch(() => {});
    return () => {
      cancelado = true;
    };
  }, [prefixoSelecionado, estado.contadores.updates, estado.episodios_allen.length]);

  async function iniciarCenario(cenario: string) {
    setOcupado(true);
    try {
      await fetch(`/api/cenarios/${cenario}?velocidade=${velocidade}`, { method: "POST" });
    } finally {
      setOcupado(false);
    }
  }

  async function pararCenario() {
    await fetch("/api/cenarios/parar", { method: "POST" });
  }

  async function limparEstado() {
    await fetch("/api/estado/limpar", { method: "POST" });
    setPrefixoSelecionado(null);
    setDetalhe(null);
  }

  return (
    <div className="app">
      <BarraControle
        estado={estado}
        conectado={conectado}
        ocupado={ocupado}
        velocidade={velocidade}
        tema={tema}
        onVelocidade={setVelocidade}
        onCenario={iniciarCenario}
        onParar={pararCenario}
        onLimpar={limparEstado}
        onAlternarTema={() => setTema((t) => (t === "escuro" ? "claro" : "escuro"))}
      />

      <main className="grade-principal">
        <LinhaTempoAllen
          episodios={estado.episodios_allen}
          prefixoSelecionado={prefixoSelecionado}
          onSelecionarPrefixo={setPrefixoSelecionado}
        />
        <MapaColetores coletores={estado.coletores} />
      </main>

      <section className="grade-inferior">
        <TabelaPrefixos
          prefixos={estado.prefixos}
          prefixoSelecionado={prefixoSelecionado}
          onSelecionar={setPrefixoSelecionado}
        />
        <GrafoRoteamento detalhe={detalhe} />
      </section>

      <FeedSituacoes itens={estado.feed_situacoes} onSelecionarPrefixo={setPrefixoSelecionado} />
    </div>
  );
}
