export interface BarraIntervalo {
  rotulo: string;
  papel: "ataque" | "defesa" | "hunting" | "queda" | "transito";
  inicio: number;
  fim: number;
  detalhe: string;
}

export interface EpisodioAllen {
  id: string;
  tipo: string;
  codigo: string;
  prefixo: string;
  titulo: string;
  resumo: string;
  relacao_allen: string;
  fase?: string;
  estrategia?: string;
  severidade: string;
  timestamp: number;
  barras: BarraIntervalo[];
}

export interface ItemFeed {
  id: string;
  tipo: string;
  codigo: string;
  severidade: string;
  prefixo: string;
  titulo: string;
  descricao: string;
  relacao_allen: string | null;
  timestamp: number;
}

export interface ColetorGeo {
  id: string;
  cidade: string;
  pais: string;
  lat: number;
  lon: number;
  projeto: string;
  total_eventos: number;
  alertas_sequestro: number;
  ultimo_ts: number | null;
  status: "ocioso" | "normal" | "alerta" | "sequestro";
}

export interface ResumoPrefixo {
  prefixo: string;
  situacoes: Record<string, number>;
  derivados: string[];
  coletores: string[];
  as_suspeito: number | null;
  nome_as_suspeito: string | null;
  as_legitimo: number | number[] | null;
  nome_as_legitimo: string | null;
  severidade: "baixa" | "media" | "alta" | "critica";
  primeiro: number | null;
  ultimo: number | null;
  qtd_rotas: number;
}

export interface Contadores {
  updates: number;
  anuncios: number;
  retiradas: number;
  alertas: Record<"S1" | "S2" | "S3", number>;
  derivados: Record<string, number>;
}

export interface EstadoSnapshot {
  contadores: Contadores;
  total_prefixos: number;
  ultimo_ts: number | null;
  eventos_por_segundo: number;
  cenario: {
    ativo: string | null;
    rodando: boolean;
    iniciado_em: number | null;
  };
  prefixos: ResumoPrefixo[];
  episodios_allen: EpisodioAllen[];
  feed_situacoes: ItemFeed[];
  coletores: ColetorGeo[];
}

export interface NoGrafo {
  id: string;
  asn?: number;
  label: string;
  tipo: "coletor" | "transito" | "legitimo" | "suspeito" | "origem";
  camada: number;
}

export interface ArestaGrafo {
  origem: string;
  destino: string;
  papel: "legitimo" | "suspeito" | "neutro";
  contagem: number;
}

export interface DetalhePrefixo {
  prefixo: string;
  situacoes: Record<string, number>;
  derivados: string[];
  coletores: string[];
  as_suspeito: number | null;
  nome_as_suspeito: string | null;
  as_legitimo: number | number[] | null;
  nome_as_legitimo: string | null;
  severidade: string;
  primeiro: number | null;
  ultimo: number | null;
  grafo: {
    nos: NoGrafo[];
    arestas: ArestaGrafo[];
  };
  episodios_allen: EpisodioAllen[];
}
