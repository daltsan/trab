package ufes.soe.bgp;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.stream.Stream;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.TestInputTopic;
import org.apache.kafka.streams.TestOutputTopic;
import org.apache.kafka.streams.TopologyTestDriver;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Testes TDD das funcionalidades da Etapa 2 no Kafka Streams:
 * GlobalKTable joins (bgp.asn e bgp.rib), SlidingWindows em D1,
 * D3 (mitigacao_sequestro com Algebra de Allen DURING/CONTAINS/OVERLAPS),
 * D4 (convergencia_path_hunting com SessionWindows e Allen MEETS/BEFORE),
 * D5 (instabilidade_transito com flatMap + SlidingWindows + Allen intersecao).
 */
class TopologiaCepTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final Path DADOS = Path.of("..", "testes", "dados");
    private static final double T0 = 1203878700.0;

    private TopologyTestDriver driver;
    private TestInputTopic<String, String> updates;
    private TestInputTopic<String, String> alertas;
    private TestInputTopic<String, String> rib;
    private TestInputTopic<String, String> asn;
    private TestOutputTopic<String, String> derivados;

    @BeforeEach
    void montar() {
        Properties config = new Properties();
        config.put(StreamsConfig.APPLICATION_ID_CONFIG, "teste-derivador-cep");
        config.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "dummy:9092");
        config.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        config.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        config.put(StreamsConfig.STATESTORE_CACHE_MAX_BYTES_CONFIG, 0);

        driver = new TopologyTestDriver(Topologia.construir(), config);
        updates = driver.createInputTopic(
                Topologia.TOPICO_UPDATES, new StringSerializer(), new StringSerializer());
        alertas = driver.createInputTopic(
                Topologia.TOPICO_ALERTAS, new StringSerializer(), new StringSerializer());
        rib = driver.createInputTopic(
                Topologia.TOPICO_RIB, new StringSerializer(), new StringSerializer());
        asn = driver.createInputTopic(
                Topologia.TOPICO_ASN, new StringSerializer(), new StringSerializer());
        derivados = driver.createOutputTopic(
                Topologia.TOPICO_DERIVADOS, new StringDeserializer(), new StringDeserializer());

        // Contexto basico nos topicos compactados
        rib.pipeInput("208.65.152.0/22",
                "{\"prefixo\":\"208.65.152.0/22\",\"as_legitimo\":36561,\"origens_legitimas\":[36561]}");
        asn.pipeInput("36561", "{\"asn\":36561,\"nome\":\"YouTube, LLC\",\"pais\":\"US\"}");
        asn.pipeInput("17557", "{\"asn\":17557,\"nome\":\"Pakistan Telecom (PTCL)\",\"pais\":\"PK\"}");
        asn.pipeInput("174", "{\"asn\":174,\"nome\":\"Cogent Communications\",\"pais\":\"US\"}");
        asn.pipeInput("2914", "{\"asn\":2914,\"nome\":\"NTT Global IP Network\",\"pais\":\"US\"}");
        asn.pipeInput("3356", "{\"asn\":3356,\"nome\":\"Lumen / Level 3\",\"pais\":\"US\"}");
    }

    @AfterEach
    void desmontar() {
        if (driver != null) {
            driver.close();
        }
    }

    // --------------------------------------------------- D1 SlidingWindows + Join

    @Test
    void d1_enriquece_nomes_dos_asns_via_global_ktable_e_cruza_fronteira_de_janela() {
        // Na TimeWindows fixa (Etapa 1), T0+298, T0+299 e T0+301 ficariam partidos.
        // Com SlidingWindows de 5 min, os 3 estao a apenas 3 s entre si e confirmam o sequestro.
        alertas.pipeInput("208.65.153.0/24", alertaS1("rrc00", T0 + 298));
        alertas.pipeInput("208.65.153.0/24", alertaS1("rrc01", T0 + 299));
        alertas.pipeInput("208.65.153.0/24", alertaS1("rrc03", T0 + 301));

        List<JsonNode> sequestros = derivadosDoTipo("sequestro_confirmado");
        assertEquals(1, sequestros.size());
        JsonNode d = sequestros.get(0);
        assertEquals("Pakistan Telecom (PTCL) (PK)", d.path("nome_as_suspeito").asText());
        assertEquals("YouTube, LLC (US)", d.path("nome_as_legitimo").asText());
        assertEquals(T0 + 298, d.path("intervalo").path("inicio").asDouble(), 0.001);
        assertEquals(T0 + 301, d.path("intervalo").path("fim").asDouble(), 0.001);
    }

    // --------------------------------------------------- D3 Mitigacao de Sequestro (Allen)

    @Test
    void d3_detecta_defesa_ativa_desagregacao_e_neutralizacao_por_algebra_de_allen() {
        // 1. Sequestro confirmado em 208.65.153.0/24 por 3 coletores [T0+10 .. T0+120]
        updates.pipeInput("208.65.153.0/24", anuncio("208.65.153.0/24", 17557, "rrc00", 3333, "[3333,3491,17557]", T0 + 10));
        updates.pipeInput("208.65.153.0/24", anuncio("208.65.153.0/24", 17557, "rrc01", 6762, "[6762,3491,17557]", T0 + 20));
        updates.pipeInput("208.65.153.0/24", anuncio("208.65.153.0/24", 17557, "rrc03", 1103, "[1103,3491,17557]", T0 + 30));

        // 2. YouTube (36561) contra-anuncia /24 durante o sequestro
        updates.pipeInput("208.65.153.0/24", anuncio("208.65.153.0/24", 36561, "rrc00", 3333, "[3333,3356,36561]", T0 + 60));
        // 3. Sequestrador segue anunciando -> sequestro ainda ativo
        updates.pipeInput("208.65.153.0/24", anuncio("208.65.153.0/24", 17557, "rrc12", 6695, "[6695,3491,17557]", T0 + 90));
        // 4. YouTube escala para /25 durante o sequestro
        updates.pipeInput("208.65.153.0/25", anuncio("208.65.153.0/25", 36561, "rrc00", 3333, "[3333,3356,36561]", T0 + 100));
        // 5. Retirada encerra o sequestro em T0+120, enquanto defesa segue ativa em T0+180 -> OVERLAPS!
        updates.pipeInput("208.65.153.0/24", retirada("208.65.153.0/24", "rrc00", 3333, T0 + 120));
        updates.pipeInput("208.65.153.0/24", anuncio("208.65.153.0/24", 36561, "rrc01", 6762, "[6762,3356,36561]", T0 + 180));

        List<JsonNode> mitigacoes = derivadosDoTipo("mitigacao_sequestro");
        assertTrue(mitigacoes.stream().anyMatch(m ->
                "defesa_ativa".equals(m.path("fase").asText())
                        && "equiparacao_prefixo".equals(m.path("estrategia").asText())),
                "esperada defesa_ativa com equiparacao_prefixo, veio: " + mitigacoes);

        assertTrue(mitigacoes.stream().anyMatch(m ->
                "defesa_ativa".equals(m.path("fase").asText())
                        && "desagregacao_subprefixo".equals(m.path("estrategia").asText())),
                "esperada desagregacao_subprefixo (/25), veio: " + mitigacoes);

        JsonNode neut = mitigacoes.stream()
                .filter(m -> "sequestro_neutralizado".equals(m.path("fase").asText()))
                .findFirst()
                .orElseThrow(() -> new AssertionError("esperada sequestro_neutralizado, veio: " + mitigacoes));
        assertEquals("OVERLAPS", neut.path("relacao_allen").asText());
        assertEquals("YouTube, LLC (US)", neut.path("nome_as_legitimo").asText());
        assertEquals("Pakistan Telecom (PTCL) (PK)", neut.path("nome_as_suspeito").asText());
    }

    @Test
    void d3_na_fixture_real_completa_de_2008_detecta_defesa_desagregacao_e_neutralizacao_overlaps() throws IOException {
        empurrar(updates, DADOS.resolve("updates_youtube_completo.jsonl"));

        List<JsonNode> mitigacoes = derivadosDoTipo("mitigacao_sequestro");
        assertTrue(mitigacoes.stream().anyMatch(m ->
                "equiparacao_prefixo".equals(m.path("estrategia").asText())),
                "esperada equiparacao /24 no caso real de 2008");
        assertTrue(mitigacoes.stream().anyMatch(m ->
                "desagregacao_subprefixo".equals(m.path("estrategia").asText())),
                "esperada desagregacao /25 no caso real de 2008");
        assertTrue(mitigacoes.stream().anyMatch(m ->
                "sequestro_neutralizado".equals(m.path("fase").asText())
                        && "OVERLAPS".equals(m.path("relacao_allen").asText())),
                "esperada neutralizacao OVERLAPS apos retiradas reais de 21:01 UTC, veio: " + mitigacoes);
    }

    // --------------------------------------------------- D4 Path Hunting (SessionWindows + Allen)

    @Test
    void d4_detecta_alongamento_progressivo_de_as_path_que_encontra_retirada() {
        String p = "198.51.100.0/24";
        updates.pipeInput(p, anuncio(p, 65001, "rrc00", 205112, "[205112,29049,65001]", T0 + 1));
        updates.pipeInput(p, anuncio(p, 65001, "rrc00", 205112, "[205112,6663,29049,65001]", T0 + 3));
        updates.pipeInput(p, anuncio(p, 65001, "rrc00", 205112, "[205112,13030,1273,29049,65001]", T0 + 6));
        updates.pipeInput(p, retirada(p, "rrc00", 205112, T0 + 10));

        List<JsonNode> hunting = derivadosDoTipo("convergencia_path_hunting");
        assertEquals(1, hunting.size(), "esperado 1 evento de path hunting, veio: " + hunting);
        JsonNode h = hunting.get(0);
        assertEquals(p, h.path("prefixo").asText());
        assertEquals(205112, h.path("peer_as").asInt());
        assertEquals("MEETS", h.path("relacao_allen").asText());
        assertEquals(3, h.path("sequencia_tamanhos").size());
        assertEquals(3, h.path("sequencia_tamanhos").get(0).asInt());
        assertEquals(4, h.path("sequencia_tamanhos").get(1).asInt());
        assertEquals(5, h.path("sequencia_tamanhos").get(2).asInt());
    }

    @Test
    void d4_ignora_prepending_adjacente_como_se_fosse_path_hunting() {
        String p = "198.51.100.0/24";
        updates.pipeInput(p, anuncio(p, 65001, "rrc00", 205112, "[205112,29049,65001]", T0 + 1));
        updates.pipeInput(p, anuncio(p, 65001, "rrc00", 205112, "[205112,29049,65001,65001]", T0 + 2));
        updates.pipeInput(p, anuncio(p, 65001, "rrc00", 205112, "[205112,29049,65001,65001,65001]", T0 + 3));
        updates.pipeInput(p, retirada(p, "rrc00", 205112, T0 + 4));

        assertTrue(derivadosDoTipo("convergencia_path_hunting").isEmpty(),
                "prepending repetindo o mesmo AS nao e path hunting");
    }

    @Test
    void d4_na_fixture_real_ao_vivo_detecta_path_hunting_em_31_171_116() throws IOException {
        empurrar(updates, DADOS.resolve("updates_live.jsonl"));

        List<JsonNode> hunting = derivadosDoTipo("convergencia_path_hunting");
        assertFalse(hunting.isEmpty(), "esperado path hunting real na fixture updates_live.jsonl");
        assertTrue(hunting.stream().anyMatch(h -> "31.171.116.0/24".equals(h.path("prefixo").asText())),
                "esperado 31.171.116.0/24 no path hunting real, veio: " + hunting);
    }

    // --------------------------------------------------- D5 Instabilidade de Transito (flatMap + Allen)

    @Test
    void d5_correlaciona_tres_prefixos_com_flapping_sobreposto_no_mesmo_as_de_transito() {
        // Tres prefixos distintos oscilando em intervalos sobrepostos passando pelo AS 3356
        flapping("198.51.100.0/24", 1001, "[1001,3356,65001]", T0 + 10);
        flapping("203.0.113.0/24", 1002, "[1002,3356,65002]", T0 + 12);
        flapping("192.0.2.0/24", 1003, "[1003,3356,65003]", T0 + 14);

        List<JsonNode> transito = derivadosDoTipo("instabilidade_transito");
        assertEquals(1, transito.size(), "esperado 1 alerta de instabilidade_transito, veio: " + transito);
        JsonNode t = transito.get(0);
        assertEquals(3356, t.path("as_transito").asInt());
        assertEquals("Lumen / Level 3 (US)", t.path("nome_as_transito").asText());
        assertEquals(3, t.path("prefixos_afetados").size());
        assertTrue(List.of("OVERLAPS", "OVERLAPPED_BY", "DURING", "CONTAINS", "STARTS", "STARTED_BY",
                "FINISHES", "FINISHED_BY", "EQUALS").contains(t.path("relacao_allen").asText()),
                "relacao_allen deve representar intersecao temporal, veio: " + t.path("relacao_allen").asText());
    }

    @Test
    void d5_nao_dispara_quando_intervalos_de_flapping_sao_disjuntos_no_tempo() {
        // Mesmo AS 3356, mas intervalos disjuntos (BEFORE): [10..20], [50..60], [90..100]
        flapping("198.51.100.0/24", 1001, "[1001,3356,65001]", T0 + 10);
        flapping("203.0.113.0/24", 1002, "[1002,3356,65002]", T0 + 50);
        flapping("192.0.2.0/24", 1003, "[1003,3356,65003]", T0 + 90);

        assertTrue(derivadosDoTipo("instabilidade_transito").isEmpty(),
                "intervalos disjuntos (BEFORE) nao caracterizam falha sistemica simultanea");
    }

    @Test
    void d5_na_fixture_real_de_transito_detecta_cogent_ou_ntt() throws IOException {
        empurrar(updates, DADOS.resolve("updates_transito_instavel.jsonl"));

        List<JsonNode> transito = derivadosDoTipo("instabilidade_transito");
        assertFalse(transito.isEmpty(), "esperada instabilidade_transito na fixture real do RIS Live");
        assertTrue(transito.stream().anyMatch(t -> t.path("as_transito").asInt() == 174
                || t.path("as_transito").asInt() == 2914),
                "esperado AS 174 (Cogent) ou AS 2914 (NTT), veio: " + transito);
    }

    // -------------------------------------------------------------- apoio

    private void flapping(String prefixo, int peerAs, String asPathJson, double inicio) {
        updates.pipeInput(prefixo, anuncio(prefixo, 65000, "rrc00", peerAs, asPathJson, inicio));
        updates.pipeInput(prefixo, retirada(prefixo, "rrc00", peerAs, inicio + 2));
        updates.pipeInput(prefixo, anuncio(prefixo, 65000, "rrc00", peerAs, asPathJson, inicio + 4));
        updates.pipeInput(prefixo, retirada(prefixo, "rrc00", peerAs, inicio + 6));
        updates.pipeInput(prefixo, anuncio(prefixo, 65000, "rrc00", peerAs, asPathJson, inicio + 8));
    }

    private void empurrar(TestInputTopic<String, String> topico, Path arquivo) throws IOException {
        try (Stream<String> linhas = Files.lines(arquivo)) {
            linhas.filter(l -> !l.isBlank())
                    .forEach(l -> topico.pipeInput(ler(l).get("prefixo").asText(), l));
        }
    }

    private List<JsonNode> derivadosDoTipo(String tipo) {
        List<JsonNode> achados = new ArrayList<>();
        for (KeyValue<String, String> kv : derivados.readKeyValuesToList()) {
            JsonNode d = ler(kv.value);
            if (tipo.equals(d.path("tipo").asText())) {
                achados.add(d);
            }
        }
        return achados;
    }

    private static String alertaS1(String coletor, double timestamp) {
        return """
                {"situacao":"S1","severidade":"media","prefixo":"208.65.153.0/24",\
                "origem_as":17557,"as_esperado":36561,"prefixo_base":"208.65.152.0/22",\
                "as_path":[6762,3491,17557],"coletor":"%s","peer_as":6762,"timestamp":%s,\
                "motivo":"origem 17557 difere da esperada 36561"}"""
                .formatted(coletor, timestamp);
    }

    private static String anuncio(String prefixo, int origemAs, String coletor, int peerAs,
                                  String asPathJson, double timestamp) {
        return """
                {"tipo":"anuncio","prefixo":"%s","origem_as":%d,"as_path":%s,\
                "coletor":"%s","peer_as":%d,"timestamp":%s}"""
                .formatted(prefixo, origemAs, asPathJson, coletor, peerAs, timestamp);
    }

    private static String retirada(String prefixo, String coletor, int peerAs, double timestamp) {
        return """
                {"tipo":"retirada","prefixo":"%s","coletor":"%s","peer_as":%d,"timestamp":%s}"""
                .formatted(prefixo, coletor, peerAs, timestamp);
    }

    private static JsonNode ler(String json) {
        try {
            return MAPPER.readTree(json);
        } catch (IOException e) {
            throw new IllegalArgumentException(json, e);
        }
    }
}
