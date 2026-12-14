"""Nucleo puro do back-end Web: acumula eventos BGP, alertas, situacoes CEP/Allen e grafo AS_PATH.

Sem rede, sem Kafka, sem FastAPI, sem time.time(), sem estado global.
"""

from collections import Counter

SEVERIDADES = ["baixa", "media", "alta", "critica"]

DERIVADOS_CONHECIDOS = (
    "sequestro_confirmado",
    "rota_instavel",
    "mitigacao_sequestro",
    "convergencia_path_hunting",
    "instabilidade_transito",
)

# Coordenadas aproximadas dos coletores RIPE RIS e RouteViews usados nas fixtures e no RIS Live
COLETORES_GEO: dict[str, dict] = {
    "rrc00": {"cidade": "Amsterdã", "pais": "NL", "lat": 52.37, "lon": 4.90, "projeto": "RIS"},
    "rrc01": {"cidade": "Londres", "pais": "GB", "lat": 51.51, "lon": -0.13, "projeto": "RIS"},
    "rrc03": {"cidade": "Amsterdã (AMS-IX)", "pais": "NL", "lat": 52.30, "lon": 4.76, "projeto": "RIS"},
    "rrc04": {"cidade": "Genebra", "pais": "CH", "lat": 46.20, "lon": 6.14, "projeto": "RIS"},
    "rrc05": {"cidade": "Viena", "pais": "AT", "lat": 48.21, "lon": 16.37, "projeto": "RIS"},
    "rrc06": {"cidade": "Tóquio", "pais": "JP", "lat": 35.68, "lon": 139.77, "projeto": "RIS"},
    "rrc07": {"cidade": "Estocolmo", "pais": "SE", "lat": 59.33, "lon": 18.07, "projeto": "RIS"},
    "rrc10": {"cidade": "Milão", "pais": "IT", "lat": 45.46, "lon": 9.19, "projeto": "RIS"},
    "rrc11": {"cidade": "Nova York", "pais": "US", "lat": 40.71, "lon": -74.01, "projeto": "RIS"},
    "rrc12": {"cidade": "Frankfurt", "pais": "DE", "lat": 50.11, "lon": 8.68, "projeto": "RIS"},
    "rrc13": {"cidade": "Moscou", "pais": "RU", "lat": 55.76, "lon": 37.62, "projeto": "RIS"},
    "rrc14": {"cidade": "Palo Alto", "pais": "US", "lat": 37.44, "lon": -122.14, "projeto": "RIS"},
    "rrc15": {"cidade": "São Paulo", "pais": "BR", "lat": -23.55, "lon": -46.63, "projeto": "RIS"},
    "rrc16": {"cidade": "Miami", "pais": "US", "lat": 25.76, "lon": -80.19, "projeto": "RIS"},
    "rrc18": {"cidade": "Barcelona", "pais": "ES", "lat": 41.39, "lon": 2.17, "projeto": "RIS"},
    "rrc19": {"cidade": "Joanesburgo", "pais": "ZA", "lat": -26.20, "lon": 28.05, "projeto": "RIS"},
    "rrc20": {"cidade": "Zurique", "pais": "CH", "lat": 47.37, "lon": 8.54, "projeto": "RIS"},
    "rrc21": {"cidade": "Paris", "pais": "FR", "lat": 48.86, "lon": 2.35, "projeto": "RIS"},
    "rrc22": {"cidade": "Bucareste", "pais": "RO", "lat": 44.43, "lon": 26.10, "projeto": "RIS"},
    "rrc23": {"cidade": "Singapura", "pais": "SG", "lat": 1.35, "lon": 103.82, "projeto": "RIS"},
    "rrc24": {"cidade": "Montevidéu", "pais": "UY", "lat": -34.90, "lon": -56.16, "projeto": "RIS"},
    "rrc25": {"cidade": "Amsterdã (NL-IX)", "pais": "NL", "lat": 52.40, "lon": 5.05, "projeto": "RIS"},
    "rrc26": {"cidade": "Dubai", "pais": "AE", "lat": 25.20, "lon": 55.27, "projeto": "RIS"},
    "route-views2": {"cidade": "Eugene (Oregon)", "pais": "US", "lat": 44.05, "lon": -123.09, "projeto": "RouteViews"},
    "route-views.linx": {"cidade": "Londres (LINX)", "pais": "GB", "lat": 51.50, "lon": 0.01, "projeto": "RouteViews"},
    "route-views.saopaulo": {"cidade": "São Paulo (IX.br)", "pais": "BR", "lat": -23.62, "lon": -46.69, "projeto": "RouteViews"},
    "route-views2.saopaulo": {"cidade": "São Paulo 2", "pais": "BR", "lat": -23.48, "lon": -46.55, "projeto": "RouteViews"},
    "route-views.rio": {"cidade": "Rio de Janeiro", "pais": "BR", "lat": -22.91, "lon": -43.17, "projeto": "RouteViews"},
    "route-views.fortaleza": {"cidade": "Fortaleza", "pais": "BR", "lat": -3.73, "lon": -38.52, "projeto": "RouteViews"},
}

LIMITE_FEED = 150
LIMITE_EPISODIOS = 80
LIMITE_PREFIXOS_MEMORIA = 2500


def criar_estado(catalogo_asn: dict | None = None) -> dict:
    coletores = {
        cid: {
            "id": cid,
            **meta,
            "total_eventos": 0,
            "alertas_sequestro": 0,
            "ultimo_ts": None,
            "status": "ocioso",
        }
        for cid, meta in COLETORES_GEO.items()
    }
    return {
        "catalogo_asn": catalogo_asn or {},
        "contadores": {
            "updates": 0,
            "anuncios": 0,
            "retiradas": 0,
            "alertas": {"S1": 0, "S2": 0, "S3": 0},
            "derivados": {k: 0 for k in DERIVADOS_CONHECIDOS},
        },
        "prefixos": {},
        "episodios_allen": [],
        "feed_situacoes": [],
        "coletores": coletores,
        "ultimo_ts": None,
    }


def _rotulo_asn(catalogo: dict, asn) -> str | None:
    if asn is None:
        return None
    if isinstance(asn, list):
        return ", ".join(_rotulo_asn(catalogo, a) or str(a) for a in asn)
    info = catalogo.get(str(asn))
    if info:
        return f"{info['nome']} ({info.get('pais', '??')})"
    return f"AS{asn}"


def _garantir_coletor(estado: dict, coletor_id: str | None) -> dict | None:
    if not coletor_id:
        return None
    if coletor_id not in estado["coletores"]:
        estado["coletores"][coletor_id] = {
            "id": coletor_id,
            "cidade": coletor_id,
            "pais": "??",
            "lat": 20.0,
            "lon": 0.0,
            "projeto": "BGP",
            "total_eventos": 0,
            "alertas_sequestro": 0,
            "ultimo_ts": None,
            "status": "ocioso",
        }
    return estado["coletores"][coletor_id]


def _garantir_prefixo(estado: dict, prefixo: str) -> dict:
    prefixos = estado["prefixos"]
    if prefixo not in prefixos:
        # Evita crescimento ilimitado em modo --live descartando prefixos neutros mais antigos
        if len(prefixos) >= LIMITE_PREFIXOS_MEMORIA:
            candidatos = sorted(
                ((k, v) for k, v in prefixos.items()
                 if not v["derivados"] and v["severidade"] == "baixa"),
                key=lambda kv: kv[1]["ultimo"] or 0,
            )
            for k, _ in candidatos[:200]:
                prefixos.pop(k, None)
        prefixos[prefixo] = {
            "prefixo": prefixo,
            "situacoes": {},
            "derivados": [],
            "coletores": [],
            "as_suspeito": None,
            "nome_as_suspeito": None,
            "as_legitimo": None,
            "nome_as_legitimo": None,
            "severidade": "baixa",
            "primeiro": None,
            "ultimo": None,
            "rotas_por_coletor": {},
        }
    return prefixos[prefixo]


def _elevar_severidade(atual: str, candidata: str) -> str:
    if candidata not in SEVERIDADES:
        return atual
    return max(atual, candidata, key=SEVERIDADES.index)


def _atualizar_tempo(linha: dict, inicio, fim) -> None:
    if inicio is not None:
        linha["primeiro"] = inicio if linha["primeiro"] is None else min(linha["primeiro"], inicio)
    if fim is not None:
        linha["ultimo"] = fim if linha["ultimo"] is None else max(linha["ultimo"], fim)


def _adicionar_coletor_linha(linha: dict, coletor: str | None) -> None:
    if coletor and coletor not in linha["coletores"]:
        linha["coletores"] = sorted(set(linha["coletores"]) | {coletor})


def _registrar_feed(estado: dict, item: dict) -> None:
    feed = estado["feed_situacoes"]
    feed.insert(0, item)
    if len(feed) > LIMITE_FEED:
        del feed[LIMITE_FEED:]


def _registrar_episodio_allen(estado: dict, episodio: dict) -> None:
    lista = estado["episodios_allen"]
    lista.insert(0, episodio)
    if len(lista) > LIMITE_EPISODIOS:
        del lista[LIMITE_EPISODIOS:]


def aplicar_evento(estado: dict, topico: str, mensagem: dict) -> dict | None:
    """Processa uma mensagem de bgp.updates, bgp.alertas ou bgp.derivados."""
    if not isinstance(mensagem, dict):
        return None
    ts = mensagem.get("timestamp")
    if isinstance(ts, (int, float)):
        estado["ultimo_ts"] = max(estado["ultimo_ts"] or 0.0, float(ts))

    if topico == "bgp.updates":
        return _aplicar_update(estado, mensagem)
    if topico == "bgp.alertas":
        return _aplicar_alerta(estado, mensagem)
    if topico == "bgp.derivados":
        return _aplicar_derivado(estado, mensagem)
    return None


def _aplicar_update(estado: dict, msg: dict) -> dict | None:
    prefixo = msg.get("prefixo")
    tipo = msg.get("tipo")
    if not prefixo or tipo not in ("anuncio", "retirada"):
        return None

    estado["contadores"]["updates"] += 1
    if tipo == "anuncio":
        estado["contadores"]["anuncios"] += 1
    else:
        estado["contadores"]["retiradas"] += 1

    coletor_id = msg.get("coletor")
    col = _garantir_coletor(estado, coletor_id)
    if col:
        col["total_eventos"] += 1
        col["ultimo_ts"] = msg.get("timestamp")
        if col["status"] == "ocioso":
            col["status"] = "normal"

    # Mantem rotas_por_coletor para prefixos ja monitorados ou amostra inicial
    if prefixo in estado["prefixos"] or len(estado["prefixos"]) < 120:
        linha = _garantir_prefixo(estado, prefixo)
        _adicionar_coletor_linha(linha, coletor_id)
        _atualizar_tempo(linha, msg.get("timestamp"), msg.get("timestamp"))
        if coletor_id and tipo == "anuncio" and msg.get("as_path"):
            origem = msg.get("origem_as")
            papel = "neutro"
            if linha["as_suspeito"] is not None and origem == linha["as_suspeito"]:
                papel = "suspeito"
            elif linha["as_legitimo"] is not None:
                legit = linha["as_legitimo"] if isinstance(linha["as_legitimo"], list) else [linha["as_legitimo"]]
                if origem in legit:
                    papel = "legitimo"
            linha["rotas_por_coletor"][coletor_id] = {
                "coletor": coletor_id,
                "origem_as": origem,
                "as_path": msg.get("as_path"),
                "timestamp": msg.get("timestamp"),
                "papel": papel,
            }

    return {"canal": "update", "prefixo": prefixo, "tipo": tipo}


def _aplicar_alerta(estado: dict, msg: dict) -> dict | None:
    prefixo = msg.get("prefixo")
    situacao = msg.get("situacao")
    if not prefixo or not situacao:
        return None

    if situacao in estado["contadores"]["alertas"]:
        estado["contadores"]["alertas"][situacao] += 1

    linha = _garantir_prefixo(estado, prefixo)
    linha["situacoes"][situacao] = linha["situacoes"].get(situacao, 0) + 1
    linha["severidade"] = _elevar_severidade(linha["severidade"], msg.get("severidade", "baixa"))
    _adicionar_coletor_linha(linha, msg.get("coletor"))
    _atualizar_tempo(linha, msg.get("timestamp"), msg.get("timestamp"))

    catalogo = estado["catalogo_asn"]
    if msg.get("as_esperado") is not None:
        linha["as_suspeito"] = msg.get("origem_as")
        linha["nome_as_suspeito"] = _rotulo_asn(catalogo, msg.get("origem_as"))
        linha["as_legitimo"] = msg.get("as_esperado")
        linha["nome_as_legitimo"] = _rotulo_asn(catalogo, msg.get("as_esperado"))

    coletor_id = msg.get("coletor")
    col = _garantir_coletor(estado, coletor_id)
    if col:
        col["total_eventos"] += 1
        col["ultimo_ts"] = msg.get("timestamp")
        if situacao in ("S1", "S2"):
            col["alertas_sequestro"] += 1
            if col["status"] != "sequestro":
                col["status"] = "alerta"

    if coletor_id and msg.get("as_path"):
        linha["rotas_por_coletor"][coletor_id] = {
            "coletor": coletor_id,
            "origem_as": msg.get("origem_as"),
            "as_path": msg.get("as_path"),
            "timestamp": msg.get("timestamp"),
            "papel": "suspeito" if situacao in ("S1", "S2") else "neutro",
        }

    return {"canal": "alerta", "situacao": situacao, "prefixo": prefixo}


def _aplicar_derivado(estado: dict, msg: dict) -> dict | None:
    tipo = msg.get("tipo")
    prefixo = msg.get("prefixo")
    if tipo not in DERIVADOS_CONHECIDOS or not prefixo:
        return None

    estado["contadores"]["derivados"][tipo] += 1
    catalogo = estado["catalogo_asn"]
    linha = _garantir_prefixo(estado, prefixo)
    if tipo not in linha["derivados"]:
        linha["derivados"].append(tipo)

    ts = msg.get("timestamp") or msg.get("janela_fim")
    _atualizar_tempo(linha, msg.get("janela_inicio") or ts, msg.get("janela_fim") or ts)

    if tipo == "sequestro_confirmado":
        linha["severidade"] = "critica"
        linha["as_suspeito"] = msg.get("as_suspeito")
        linha["nome_as_suspeito"] = msg.get("nome_as_suspeito") or _rotulo_asn(catalogo, msg.get("as_suspeito"))
        linha["as_legitimo"] = msg.get("as_legitimo")
        linha["nome_as_legitimo"] = msg.get("nome_as_legitimo") or _rotulo_asn(catalogo, msg.get("as_legitimo"))
        for cid in msg.get("coletores") or []:
            _adicionar_coletor_linha(linha, cid)
            col = _garantir_coletor(estado, cid)
            if col:
                col["status"] = "sequestro"
        _registrar_feed(estado, {
            "id": f"d1-{prefixo}-{ts}",
            "tipo": tipo,
            "codigo": "D1",
            "severidade": "critica",
            "prefixo": prefixo,
            "titulo": f"Sequestro confirmado em {prefixo}",
            "descricao": (f"{linha['nome_as_suspeito']} anuncia bloco de {linha['nome_as_legitimo']} "
                          f"({len(msg.get('coletores') or [])} coletores, confiança {msg.get('confianca')})"),
            "relacao_allen": None,
            "timestamp": ts,
        })

    elif tipo == "rota_instavel":
        linha["severidade"] = _elevar_severidade(linha["severidade"], "media")
        peer_label = msg.get("nome_peer_as") or f"AS{msg.get('peer_as')}"
        _registrar_feed(estado, {
            "id": f"d2-{prefixo}-{msg.get('peer_as')}-{ts}",
            "tipo": tipo,
            "codigo": "D2",
            "severidade": "media",
            "prefixo": prefixo,
            "titulo": f"Rota instável (flapping) em {prefixo}",
            "descricao": f"{msg.get('alternancias')} alternâncias anúncio↔retirada no peer {peer_label}",
            "relacao_allen": None,
            "timestamp": ts,
        })

    elif tipo == "mitigacao_sequestro":
        fase = msg.get("fase", "defesa_ativa")
        estrategia = msg.get("estrategia", "equiparacao_prefixo")
        rel = msg.get("relacao_allen", "CONTAINS")
        nome_leg = msg.get("nome_as_legitimo") or _rotulo_asn(catalogo, msg.get("as_legitimo"))
        nome_susp = msg.get("nome_as_suspeito") or _rotulo_asn(catalogo, msg.get("as_suspeito"))
        linha["as_suspeito"] = msg.get("as_suspeito")
        linha["nome_as_suspeito"] = nome_susp
        linha["as_legitimo"] = msg.get("as_legitimo")
        linha["nome_as_legitimo"] = nome_leg
        linha["severidade"] = _elevar_severidade(linha["severidade"], "alta")

        if fase == "sequestro_neutralizado":
            titulo = f"Sequestro neutralizado em {msg.get('prefixo_alvo') or prefixo}"
            desc = (f"Intervalo de ataque de {nome_susp} encerrou enquanto defesa de {nome_leg} "
                    f"permaneceu ativa (Allen: {rel}).")
        elif estrategia == "desagregacao_subprefixo":
            titulo = f"Defesa escalada (/25) contra sequestro em {msg.get('prefixo_alvo') or prefixo}"
            desc = (f"{nome_leg} desagregou sub-prefixos ({', '.join(msg.get('prefixos_defesa') or [prefixo])}) "
                    f"durante ataque ativo de {nome_susp} (Allen: {rel}).")
        else:
            titulo = f"Contra-anúncio defensivo em {msg.get('prefixo_alvo') or prefixo}"
            desc = (f"{nome_leg} contra-anunciou {prefixo} durante ataque de {nome_susp} "
                    f"(Allen: {rel}).")

        iv_seq = msg.get("intervalo_sequestro") or {}
        iv_def = msg.get("intervalo_defesa") or {}
        ep = {
            "id": f"d3-{prefixo}-{fase}-{estrategia}-{ts}",
            "tipo": tipo,
            "codigo": "D3",
            "prefixo": msg.get("prefixo_alvo") or prefixo,
            "titulo": titulo,
            "resumo": desc,
            "relacao_allen": rel,
            "fase": fase,
            "estrategia": estrategia,
            "severidade": "critica" if fase == "sequestro_neutralizado" else "alta",
            "timestamp": ts,
            "barras": [
                {
                    "rotulo": f"Sequestro · {nome_susp}",
                    "papel": "ataque",
                    "inicio": iv_seq.get("inicio", ts),
                    "fim": iv_seq.get("fim", ts),
                    "detalhe": msg.get("prefixo_alvo") or prefixo,
                },
                {
                    "rotulo": f"Defesa ({estrategia.replace('_', ' ')}) · {nome_leg}",
                    "papel": "defesa",
                    "inicio": iv_def.get("inicio", ts),
                    "fim": iv_def.get("fim", ts),
                    "detalhe": ", ".join(msg.get("prefixos_defesa") or [prefixo]),
                },
            ],
        }
        _registrar_episodio_allen(estado, ep)
        _registrar_feed(estado, {
            "id": ep["id"],
            "tipo": tipo,
            "codigo": "D3",
            "severidade": ep["severidade"],
            "prefixo": ep["prefixo"],
            "titulo": titulo,
            "descricao": desc,
            "relacao_allen": rel,
            "timestamp": ts,
        })

    elif tipo == "convergencia_path_hunting":
        linha["severidade"] = _elevar_severidade(linha["severidade"], "alta")
        seq = msg.get("sequencia_tamanhos") or []
        seq_txt = "→".join(str(x) for x in seq)
        rel = msg.get("relacao_allen", "MEETS")
        peer_nome = msg.get("nome_peer_as") or _rotulo_asn(catalogo, msg.get("peer_as"))
        iv_h = msg.get("intervalo_hunting") or {}
        iv_q = msg.get("intervalo_queda") or {}
        titulo = f"Path Hunting precedendo queda em {prefixo}"
        desc = f"Peer {peer_nome} explorou caminhos crescentes [{seq_txt}] antes da retirada (Allen: {rel})."
        ep = {
            "id": f"d4-{prefixo}-{msg.get('peer_as')}-{ts}",
            "tipo": tipo,
            "codigo": "D4",
            "prefixo": prefixo,
            "titulo": titulo,
            "resumo": desc,
            "relacao_allen": rel,
            "severidade": "alta",
            "timestamp": ts,
            "barras": [
                {
                    "rotulo": f"Exploração AS_PATH [{seq_txt}]",
                    "papel": "hunting",
                    "inicio": iv_h.get("inicio", ts),
                    "fim": iv_h.get("fim", ts),
                    "detalhe": f"peer {peer_nome}",
                },
                {
                    "rotulo": "Retirada de rota (W)",
                    "papel": "queda",
                    "inicio": iv_q.get("inicio", ts),
                    "fim": iv_q.get("fim", ts),
                    "detalhe": "perda de alcançabilidade",
                },
            ],
        }
        _registrar_episodio_allen(estado, ep)
        _registrar_feed(estado, {
            "id": ep["id"],
            "tipo": tipo,
            "codigo": "D4",
            "severidade": "alta",
            "prefixo": prefixo,
            "titulo": titulo,
            "descricao": desc,
            "relacao_allen": rel,
            "timestamp": ts,
        })

    elif tipo == "instabilidade_transito":
        linha["severidade"] = "critica"
        asn_t = msg.get("as_transito")
        nome_t = msg.get("nome_as_transito") or _rotulo_asn(catalogo, asn_t)
        afetados = msg.get("prefixos_afetados") or []
        rel = msg.get("relacao_allen", "OVERLAPS")
        iv_map = msg.get("intervalos_prefixos") or {}
        titulo = f"Falha sistêmica em trânsito: {nome_t}"
        desc = (f"{len(afetados)} prefixos oscilaram em intervalos sobrepostos através de "
                f"AS {asn_t} ({nome_t}) (Allen: {rel}).")
        barras = [
            {
                "rotulo": pref,
                "papel": "transito",
                "inicio": iv.get("inicio", ts),
                "fim": iv.get("fim", ts),
                "detalhe": f"via AS {asn_t}",
            }
            for pref, iv in sorted(iv_map.items())[:6]
        ]
        ep = {
            "id": f"d5-as{asn_t}-{ts}",
            "tipo": tipo,
            "codigo": "D5",
            "prefixo": prefixo,
            "titulo": titulo,
            "resumo": desc,
            "relacao_allen": rel,
            "severidade": "critica",
            "timestamp": ts,
            "barras": barras,
        }
        _registrar_episodio_allen(estado, ep)
        _registrar_feed(estado, {
            "id": ep["id"],
            "tipo": tipo,
            "codigo": "D5",
            "severidade": "critica",
            "prefixo": prefixo,
            "titulo": titulo,
            "descricao": desc,
            "relacao_allen": rel,
            "timestamp": ts,
        })

    return {"canal": "derivado", "tipo": tipo, "prefixo": prefixo}


def _prioridade_prefixo(linha: dict) -> tuple:
    tem_sequestro = "sequestro_confirmado" in linha["derivados"] or "mitigacao_sequestro" in linha["derivados"]
    tem_derivado = bool(linha["derivados"])
    return (
        not tem_sequestro,
        not tem_derivado,
        -SEVERIDADES.index(linha["severidade"]),
        -(linha["ultimo"] or 0.0),
    )


def resumo_publico(estado: dict, limite_prefixos: int = 80) -> dict:
    ordenadas = sorted(estado["prefixos"].values(), key=_prioridade_prefixo)
    prefixos_resumo = [
        {
            "prefixo": r["prefixo"],
            "situacoes": dict(r["situacoes"]),
            "derivados": list(r["derivados"]),
            "coletores": list(r["coletores"]),
            "as_suspeito": r["as_suspeito"],
            "nome_as_suspeito": r["nome_as_suspeito"],
            "as_legitimo": r["as_legitimo"],
            "nome_as_legitimo": r["nome_as_legitimo"],
            "severidade": r["severidade"],
            "primeiro": r["primeiro"],
            "ultimo": r["ultimo"],
            "qtd_rotas": len(r["rotas_por_coletor"]),
        }
        for r in ordenadas[:limite_prefixos]
    ]
    return {
        "contadores": estado["contadores"],
        "total_prefixos": len(estado["prefixos"]),
        "ultimo_ts": estado["ultimo_ts"],
        "prefixos": prefixos_resumo,
        "episodios_allen": list(estado["episodios_allen"]),
        "feed_situacoes": list(estado["feed_situacoes"][:60]),
        "coletores": list(estado["coletores"].values()),
    }


def detalhe_prefixo(estado: dict, prefixo: str) -> dict | None:
    linha = estado["prefixos"].get(prefixo)
    if linha is None:
        return None
    catalogo = estado["catalogo_asn"]
    nos: dict[str, dict] = {}
    arestas_cont: Counter[tuple[str, str, str]] = Counter()

    legit_set = set()
    if isinstance(linha["as_legitimo"], list):
        legit_set = set(linha["as_legitimo"])
    elif linha["as_legitimo"] is not None:
        legit_set = {linha["as_legitimo"]}

    for rota in linha["rotas_por_coletor"].values():
        cid = rota["coletor"]
        nos[cid] = {"id": cid, "label": cid, "tipo": "coletor", "camada": 0}
        path = [a for a in (rota.get("as_path") or []) if isinstance(a, int)]
        if not path:
            continue
        # Colapsa prepending para visualizacao limpa do grafo
        limpo = []
        for a in path:
            if not limpo or limpo[-1] != a:
                limpo.append(a)
        origem = limpo[-1]
        papel = rota.get("papel", "neutro")
        if linha["as_suspeito"] is not None and origem == linha["as_suspeito"]:
            papel = "suspeito"
        elif origem in legit_set:
            papel = "legitimo"

        anterior = cid
        for idx, asn in enumerate(limpo):
            no_id = f"AS{asn}"
            if idx == len(limpo) - 1:
                tipo_no = "suspeito" if papel == "suspeito" else ("legitimo" if papel == "legitimo" else "origem")
                camada = 2
            else:
                tipo_no = "transito"
                camada = 1
            if no_id not in nos or tipo_no in ("suspeito", "legitimo"):
                nos[no_id] = {
                    "id": no_id,
                    "asn": asn,
                    "label": _rotulo_asn(catalogo, asn) or no_id,
                    "tipo": tipo_no,
                    "camada": camada,
                }
            arestas_cont[(anterior, no_id, papel)] += 1
            anterior = no_id

    episodios = [e for e in estado["episodios_allen"] if e["prefixo"] == prefixo]
    return {
        "prefixo": linha["prefixo"],
        "situacoes": dict(linha["situacoes"]),
        "derivados": list(linha["derivados"]),
        "coletores": list(linha["coletores"]),
        "as_suspeito": linha["as_suspeito"],
        "nome_as_suspeito": linha["nome_as_suspeito"],
        "as_legitimo": linha["as_legitimo"],
        "nome_as_legitimo": linha["nome_as_legitimo"],
        "severidade": linha["severidade"],
        "primeiro": linha["primeiro"],
        "ultimo": linha["ultimo"],
        "grafo": {
            "nos": list(nos.values()),
            "arestas": [
                {"origem": o, "destino": d, "papel": p, "contagem": c}
                for (o, d, p), c in arestas_cont.items()
            ],
        },
        "episodios_allen": episodios,
    }
