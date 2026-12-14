"""Testes unitarios (TDD) do nucleo puro e da API FastAPI do back-end Web."""

from fastapi.testclient import TestClient

from web.backend.nucleo import (
    aplicar_evento,
    criar_estado,
    detalhe_prefixo,
    resumo_publico,
)
from web.backend.servidor import criar_app

CATALOGO = {
    "36561": {"asn": 36561, "nome": "YouTube, LLC", "pais": "US"},
    "17557": {"asn": 17557, "nome": "Pakistan Telecom (PTCL)", "pais": "PK"},
    "3491": {"asn": 3491, "nome": "PCCW Global", "pais": "HK"},
    "3356": {"asn": 3356, "nome": "Lumen / Level 3", "pais": "US"},
}


def test_update_e_alerta_alimentam_contadores_coletores_e_grafo_as_path():
    estado = criar_estado(CATALOGO)
    aplicar_evento(estado, "bgp.updates", {
        "tipo": "anuncio",
        "prefixo": "208.65.153.0/24",
        "origem_as": 17557,
        "as_path": [3333, 3491, 17557],
        "coletor": "rrc00",
        "peer_as": 3333,
        "timestamp": 1203878877.0,
    })
    aplicar_evento(estado, "bgp.alertas", {
        "situacao": "S1",
        "severidade": "media",
        "prefixo": "208.65.153.0/24",
        "origem_as": 17557,
        "as_esperado": 36561,
        "as_path": [3333, 3491, 17557],
        "coletor": "rrc00",
        "peer_as": 3333,
        "timestamp": 1203878877.0,
    })

    resumo = resumo_publico(estado)
    assert resumo["contadores"]["updates"] == 1
    assert resumo["contadores"]["alertas"]["S1"] == 1
    assert any(c["id"] == "rrc00" and c["status"] == "alerta" for c in resumo["coletores"])

    detalhe = detalhe_prefixo(estado, "208.65.153.0/24")
    assert detalhe is not None
    assert detalhe["nome_as_suspeito"] == "Pakistan Telecom (PTCL) (PK)"
    assert detalhe["nome_as_legitimo"] == "YouTube, LLC (US)"
    ids_nos = {n["id"] for n in detalhe["grafo"]["nos"]}
    assert {"rrc00", "AS3333", "AS3491", "AS17557"}.issubset(ids_nos)
    assert any(a["papel"] == "suspeito" for a in detalhe["grafo"]["arestas"])


def test_mitigacao_sequestro_gera_episodio_allen_com_barras_de_ataque_e_defesa():
    estado = criar_estado(CATALOGO)
    aplicar_evento(estado, "bgp.derivados", {
        "tipo": "mitigacao_sequestro",
        "prefixo": "208.65.153.0/24",
        "prefixo_alvo": "208.65.153.0/24",
        "prefixo_base": "208.65.152.0/22",
        "as_legitimo": 36561,
        "nome_as_legitimo": "YouTube, LLC (US)",
        "as_suspeito": 17557,
        "nome_as_suspeito": "Pakistan Telecom (PTCL) (PK)",
        "fase": "sequestro_neutralizado",
        "estrategia": "desagregacao_subprefixo",
        "relacao_allen": "OVERLAPS",
        "intervalo_sequestro": {"inicio": 1203878874.0, "fim": 1203886899.0},
        "intervalo_defesa": {"inicio": 1203883645.0, "fim": 1203887006.0},
        "timestamp": 1203887006.0,
    })

    resumo = resumo_publico(estado)
    assert resumo["contadores"]["derivados"]["mitigacao_sequestro"] == 1
    assert len(resumo["episodios_allen"]) == 1
    ep = resumo["episodios_allen"][0]
    assert ep["relacao_allen"] == "OVERLAPS"
    assert ep["tipo"] == "mitigacao_sequestro"
    assert len(ep["barras"]) == 2
    assert ep["barras"][0]["papel"] == "ataque"
    assert ep["barras"][1]["papel"] == "defesa"


def test_path_hunting_e_instabilidade_transito_entram_na_linha_do_tempo_allen():
    estado = criar_estado(CATALOGO)
    aplicar_evento(estado, "bgp.derivados", {
        "tipo": "convergencia_path_hunting",
        "prefixo": "31.171.116.0/24",
        "peer_as": 205112,
        "nome_peer_as": "AS205112",
        "sequencia_tamanhos": [3, 4, 5],
        "caminhos_observados": [[205112, 29049, 215148], [205112, 6663, 29049, 215148]],
        "relacao_allen": "MEETS",
        "intervalo_hunting": {"inicio": 1789933650.0, "fim": 1789933655.0},
        "intervalo_queda": {"inicio": 1789933656.0, "fim": 1789933656.0},
        "timestamp": 1789933656.0,
    })
    aplicar_evento(estado, "bgp.derivados", {
        "tipo": "instabilidade_transito",
        "prefixo": "transito:AS3356",
        "as_transito": 3356,
        "nome_as_transito": "Lumen / Level 3 (US)",
        "prefixos_afetados": ["198.51.100.0/24", "203.0.113.0/24", "192.0.2.0/24"],
        "relacao_allen": "OVERLAPS",
        "intervalos_prefixos": {
            "198.51.100.0/24": {"inicio": 100.0, "fim": 110.0},
            "203.0.113.0/24": {"inicio": 102.0, "fim": 112.0},
            "192.0.2.0/24": {"inicio": 104.0, "fim": 114.0},
        },
        "timestamp": 114.0,
    })

    episodios = resumo_publico(estado)["episodios_allen"]
    assert len(episodios) == 2
    tipos = {e["tipo"]: e for e in episodios}
    assert tipos["convergencia_path_hunting"]["relacao_allen"] == "MEETS"
    assert len(tipos["instabilidade_transito"]["barras"]) == 3


def test_api_fastapi_expoe_estado_allen_e_limpeza_sem_kafka():
    app = criar_app(iniciar_consumidor=False)
    cliente = TestClient(app)

    r = cliente.get("/api/estado")
    assert r.status_code == 200
    dados = r.json()
    assert "contadores" in dados
    assert "episodios_allen" in dados
    assert "coletores" in dados

    r_allen = cliente.get("/api/allen")
    assert r_allen.status_code == 200
    assert r_allen.json() == []

    r_limpar = cliente.post("/api/estado/limpar")
    assert r_limpar.status_code == 200
    assert r_limpar.json()["ok"] is True
