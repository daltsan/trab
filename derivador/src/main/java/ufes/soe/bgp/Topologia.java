package ufes.soe.bgp;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.kstream.Branched;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.GlobalKTable;
import org.apache.kafka.streams.kstream.Grouped;
import org.apache.kafka.streams.kstream.JoinWindows;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.Named;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.kstream.SessionWindows;
import org.apache.kafka.streams.kstream.SlidingWindows;
import org.apache.kafka.streams.kstream.StreamJoined;
import org.apache.kafka.streams.kstream.TimeWindows;
import org.apache.kafka.streams.kstream.Windowed;
import org.apache.kafka.streams.processor.TimestampExtractor;
import org.apache.kafka.streams.processor.api.FixedKeyProcessor;
import org.apache.kafka.streams.processor.api.FixedKeyProcessorContext;
import org.apache.kafka.streams.processor.api.FixedKeyRecord;
import org.apache.kafka.streams.state.KeyValueStore;
import org.apache.kafka.streams.state.ReadOnlyKeyValueStore;
import org.apache.kafka.streams.state.Stores;
import org.apache.kafka.streams.state.ValueAndTimestamp;

import ufes.soe.bgp.allen.Intervalo;
import ufes.soe.bgp.allen.RelacaoAllen;

/**
 * Topologia CEP pura do derivador Kafka Streams (D1 a D5).
 *
 * <p>Consome eventos primitivos ({@code bgp.updates}), alertas simples ({@code bgp.alertas}) e
 * duas tabelas compactadas de referencia ({@code bgp.rib} e {@code bgp.asn}), publicando eventos
 * compostos e situacoes inferidas por Algebra de Intervalos de Allen em {@code bgp.derivados}.
 *
 * <ul>
 *   <li><b>D1 · sequestro_confirmado</b>: {@code SlidingWindows} (5 min) + {@code GlobalKTable} join.</li>
 *   <li><b>D2 · rota_instavel</b>: {@code TimeWindows} (5 min) + extracao de ASNs de transito.</li>
 *   <li><b>D3 · mitigacao_sequestro</b>: {@code GlobalStore} RIB + {@code split/branch} +
 *       {@code KStream-KStream join} ({@code JoinWindows}) + Allen ({@code CONTAINS}/{@code DURING}/{@code OVERLAPS}).</li>
 *   <li><b>D4 · convergencia_path_hunting</b>: {@code SessionWindows} (lacuna 60 s) + Allen ({@code MEETS}/{@code BEFORE}).</li>
 *   <li><b>D5 · instabilidade_transito</b>: {@code flatMap} + {@code SlidingWindows} + Allen (intersecao temporal).</li>
 * </ul>
 */
public final class Topologia {

    public static final String TOPICO_UPDATES = "bgp.updates";
    public static final String TOPICO_ALERTAS = "bgp.alertas";
    public static final String TOPICO_RIB = "bgp.rib";
    public static final String TOPICO_ASN = "bgp.asn";
    public static final String TOPICO_DERIVADOS = "bgp.derivados";

    static final String STORE_RIB = "rib-store";
    static final String STORE_DEDUP_D1 = "dedup-d1-store";
    static final String STORE_DEDUP_D3 = "dedup-d3-store";
    static final String STORE_DEDUP_D5 = "dedup-d5-store";

    static final Duration JANELA = Duration.ofMinutes(5);
    static final Duration JANELA_JOIN_MITIGACAO = Duration.ofHours(3);
    static final Duration LACUNA_SESSAO_HUNTING = Duration.ofSeconds(60);
    static final long TOLERANCIA_MEETS_MS = 30_000L;

    /** D1/D3 so confirmam sequestro quando 3 coletores independentes concordam. */
    static final int MIN_COLETORES = 3;

    /** D2 so acende a partir da 4a alternancia anuncio/retirada na janela. */
    static final int MIN_ALTERNANCIAS = 4;

    /** D4 exige pelo menos 3 patamares estritamente crescentes de AS_PATH antes da retirada. */
    static final int MIN_PATAMARES_HUNTING = 3;

    /** D5 exige pelo menos 3 prefixos distintos oscilando em intervalos sobrepostos no mesmo AS de transito. */
    static final int MIN_PREFIXOS_TRANSITO = 3;

    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final TimestampExtractor TEMPO_DO_EVENTO = new TempoDoEvento();

    private Topologia() {
    }

    public static Topology construir() {
        StreamsBuilder construtor = new StreamsBuilder();

        // Tabelas globais compactadas de referencia (bgp.rib e bgp.asn)
        construtor.globalTable(
                TOPICO_RIB,
                Consumed.with(Serdes.String(), Serdes.String()),
                Materialized.<String, String, KeyValueStore<Bytes, byte[]>>as(STORE_RIB)
                        .withKeySerde(Serdes.String())
                        .withValueSerde(Serdes.String()));

        GlobalKTable<String, String> tabelaAsn = construtor.globalTable(
                TOPICO_ASN,
                Consumed.with(Serdes.String(), Serdes.String()));

        // State stores locais de deduplicacao para janelas deslizantes e joins
        registrarStoreCooldown(construtor, STORE_DEDUP_D1);
        registrarStoreCooldown(construtor, STORE_DEDUP_D3);
        registrarStoreCooldown(construtor, STORE_DEDUP_D5);

        // Fontes unicas (Kafka Streams nao permite registrar o mesmo topico duas vezes)
        KStream<String, String> alertas = construtor.stream(
                TOPICO_ALERTAS,
                Consumed.with(Serdes.String(), Serdes.String())
                        .withTimestampExtractor(TEMPO_DO_EVENTO));

        KStream<String, String> updates = construtor.stream(
                TOPICO_UPDATES,
                Consumed.with(Serdes.String(), Serdes.String())
                        .withTimestampExtractor(TEMPO_DO_EVENTO));

        KStream<String, String> d1 = sequestroConfirmado(alertas, tabelaAsn);
        KStream<String, String> d2 = rotaInstavel(updates, tabelaAsn);
        KStream<String, String> d3 = mitigacaoSequestro(updates, tabelaAsn);
        KStream<String, String> d4 = convergenciaPathHunting(updates, tabelaAsn);
        KStream<String, String> d5 = instabilidadeTransito(d2, tabelaAsn);

        d1.merge(d2)
                .merge(d3)
                .merge(d4)
                .merge(d5)
                .to(TOPICO_DERIVADOS, Produced.with(Serdes.String(), Serdes.String()));

        return construtor.build();
    }

    private static void registrarStoreCooldown(StreamsBuilder construtor, String nome) {
        construtor.addStateStore(Stores.keyValueStoreBuilder(
                Stores.inMemoryKeyValueStore(nome),
                Serdes.String(),
                Serdes.Long()));
    }

    // ------------------------------------------------------------ D1 (SlidingWindows + GlobalKTable)

    private static KStream<String, String> sequestroConfirmado(
            KStream<String, String> alertas,
            GlobalKTable<String, String> tabelaAsn) {

        KStream<String, String> s1 = alertas
                .filter((chave, alerta) -> "S1".equals(ler(alerta).path("situacao").asText()))
                .selectKey((chave, alerta) -> {
                    JsonNode a = ler(alerta);
                    return a.path("prefixo").asText() + "|" + a.path("origem_as").asText();
                });

        KStream<String, String> confirmados = s1
                .groupByKey(Grouped.with(Serdes.String(), Serdes.String()))
                .windowedBy(SlidingWindows.ofTimeDifferenceWithNoGrace(JANELA))
                .aggregate(
                        Topologia::coletoresVazio,
                        Topologia::acumularColetor,
                        Materialized.with(Serdes.String(), Serdes.String()))
                .toStream()
                .filter((janela, acumulado) -> ler(acumulado).path("emitir").asBoolean())
                .map((janela, acumulado) -> KeyValue.pair(
                        janela.key(),
                        montarSequestro(janela, acumulado)))
                .processValues(() -> new FiltroCooldown(STORE_DEDUP_D1, JANELA.toMillis()), STORE_DEDUP_D1)
                .filter((chave, valor) -> valor != null)
                .selectKey((chave, valor) -> ler(valor).path("prefixo").asText());

        return enriquecerCampoAsn(
                enriquecerCampoAsn(confirmados, tabelaAsn, "as_suspeito", "nome_as_suspeito"),
                tabelaAsn, "as_legitimo", "nome_as_legitimo");
    }

    private static String coletoresVazio() {
        ObjectNode vazio = MAPPER.createObjectNode();
        vazio.putArray("coletores");
        vazio.put("primeiro_ms", Long.MAX_VALUE);
        vazio.put("ultimo_ms", 0L);
        vazio.put("emitido", false);
        vazio.put("emitir", false);
        return vazio.toString();
    }

    private static String acumularColetor(String chave, String alerta, String acumulado) {
        JsonNode a = ler(alerta);
        ObjectNode estado = (ObjectNode) ler(acumulado);
        ArrayNode coletores = (ArrayNode) estado.get("coletores");

        String coletor = a.path("coletor").asText();
        boolean inedito = true;
        for (JsonNode visto : coletores) {
            if (visto.asText().equals(coletor)) {
                inedito = false;
                break;
            }
        }
        if (inedito) {
            coletores.add(coletor);
        }

        long tsMs = tempoMs(a);
        long primeiro = Math.min(estado.path("primeiro_ms").asLong(Long.MAX_VALUE), tsMs);
        long ultimo = Math.max(estado.path("ultimo_ms").asLong(0L), tsMs);
        estado.put("primeiro_ms", primeiro);
        estado.put("ultimo_ms", ultimo);

        estado.put("prefixo", a.path("prefixo").asText());
        estado.put("as_suspeito", a.path("origem_as").asLong());
        estado.set("as_legitimo", a.get("as_esperado"));

        boolean emitir = !estado.path("emitido").asBoolean() && coletores.size() >= MIN_COLETORES;
        estado.put("emitir", emitir);
        if (emitir) {
            estado.put("emitido", true);
        }
        return estado.toString();
    }

    private static String montarSequestro(Windowed<String> janela, String acumulado) {
        JsonNode estado = ler(acumulado);
        ObjectNode d = MAPPER.createObjectNode();
        d.put("tipo", "sequestro_confirmado");
        d.put("prefixo", estado.path("prefixo").asText());
        d.set("as_legitimo", estado.get("as_legitimo"));
        d.put("as_suspeito", estado.path("as_suspeito").asLong());
        d.set("coletores", estado.get("coletores"));
        d.put("confianca", confianca(estado.get("coletores").size()));
        datarJanela(d, janela);
        Intervalo intervalo = new Intervalo(
                estado.path("primeiro_ms").asLong(),
                estado.path("ultimo_ms").asLong());
        d.set("intervalo", jsonIntervalo(intervalo));
        d.put("timestamp", intervalo.fimSegundos());
        return d.toString();
    }

    /** Confianca = 1 - 1/n_coletores: 0.67 com tres, 0.83 com seis. Duas casas. */
    static double confianca(int coletores) {
        return Math.round((1.0 - 1.0 / coletores) * 100) / 100.0;
    }

    // ------------------------------------------------------------ D2 (TimeWindows + AS transito)

    private static KStream<String, String> rotaInstavel(
            KStream<String, String> updates,
            GlobalKTable<String, String> tabelaAsn) {

        KStream<String, String> instaveis = updates
                .selectKey((chave, evento) -> {
                    JsonNode e = ler(evento);
                    return e.path("prefixo").asText() + "|" + e.path("peer_as").asText();
                })
                .groupByKey(Grouped.with(Serdes.String(), Serdes.String()))
                .windowedBy(TimeWindows.ofSizeWithNoGrace(JANELA))
                .aggregate(
                        Topologia::alternanciasVazio,
                        Topologia::acumularAlternancia,
                        Materialized.with(Serdes.String(), Serdes.String()))
                .toStream()
                .filter((janela, acumulado) -> ler(acumulado).path("emitir").asBoolean())
                .map(Topologia::montarRotaInstavel);

        return enriquecerCampoAsn(instaveis, tabelaAsn, "peer_as", "nome_peer_as");
    }

    private static String alternanciasVazio() {
        ObjectNode vazio = MAPPER.createObjectNode();
        vazio.putNull("ultimo_tipo");
        vazio.put("alternancias", 0);
        vazio.put("primeiro_ms", Long.MAX_VALUE);
        vazio.put("ultimo_ms", 0L);
        vazio.putArray("as_transito");
        vazio.put("emitido", false);
        vazio.put("emitir", false);
        return vazio.toString();
    }

    private static String acumularAlternancia(String chave, String evento, String acumulado) {
        JsonNode e = ler(evento);
        ObjectNode estado = (ObjectNode) ler(acumulado);

        String tipo = e.path("tipo").asText();
        String ultimo = estado.path("ultimo_tipo").isNull() ? null : estado.path("ultimo_tipo").asText();
        int alternancias = estado.path("alternancias").asInt();
        if (ultimo != null && !ultimo.equals(tipo)) {
            alternancias++;
        }
        estado.put("ultimo_tipo", tipo);
        estado.put("alternancias", alternancias);
        estado.put("prefixo", e.path("prefixo").asText());
        estado.put("peer_as", e.path("peer_as").asLong());

        long tsMs = tempoMs(e);
        estado.put("primeiro_ms", Math.min(estado.path("primeiro_ms").asLong(Long.MAX_VALUE), tsMs));
        estado.put("ultimo_ms", Math.max(estado.path("ultimo_ms").asLong(0L), tsMs));

        // Coleta ASNs intermediarios de transito (excluindo peer_as na ponta e origem_as no fim)
        ArrayNode transito = (ArrayNode) estado.get("as_transito");
        Set<Long> jaVistos = new LinkedHashSet<>();
        for (JsonNode n : transito) {
            jaVistos.add(n.asLong());
        }
        for (long asnTransito : extrairAsnsTransito(e.path("as_path"))) {
            if (jaVistos.add(asnTransito)) {
                transito.add(asnTransito);
            }
        }

        boolean emitir = !estado.path("emitido").asBoolean() && alternancias >= MIN_ALTERNANCIAS;
        estado.put("emitir", emitir);
        if (emitir) {
            estado.put("emitido", true);
        }
        return estado.toString();
    }

    private static KeyValue<String, String> montarRotaInstavel(Windowed<String> janela, String acumulado) {
        JsonNode estado = ler(acumulado);
        ObjectNode d = MAPPER.createObjectNode();
        d.put("tipo", "rota_instavel");
        d.put("prefixo", estado.path("prefixo").asText());
        d.put("peer_as", estado.path("peer_as").asLong());
        d.put("alternancias", estado.path("alternancias").asInt());
        d.set("as_transito", estado.get("as_transito"));
        datarJanela(d, janela);
        Intervalo intervalo = new Intervalo(
                estado.path("primeiro_ms").asLong(),
                estado.path("ultimo_ms").asLong());
        d.set("intervalo", jsonIntervalo(intervalo));
        d.put("timestamp", intervalo.fimSegundos());
        return KeyValue.pair(estado.path("prefixo").asText(), d.toString());
    }

    // ------------------------------------------------------------ D3 (KStream-KStream Join + Allen)

    private static KStream<String, String> mitigacaoSequestro(
            KStream<String, String> updates,
            GlobalKTable<String, String> tabelaAsn) {

        // 1. Consulta o GlobalStore de bgp.rib por supernet mais especifico e reparticiona por prefixo_base
        KStream<String, String> monitorados = updates
                .processValues(EnriquecedorRib::new)
                .filter((chave, valor) -> valor != null)
                .selectKey((chave, valor) -> ler(valor).path("prefixo_base").asText());

        // 2. Ramifica (split/branch) em fluxo de ataque/retirada vs fluxo de defesa legitima em sub-prefixos
        Map<String, KStream<String, String>> ramos = monitorados.split(Named.as("d3-"))
                .branch((chave, valor) -> ehEventoDeAtaqueOuRetirada(ler(valor)), Branched.as("ataque"))
                .branch((chave, valor) -> ehEventoDeDefesaLegitima(ler(valor)), Branched.as("defesa"))
                .noDefaultBranch();

        KStream<String, String> intervalosSequestro = ramos.get("d3-ataque")
                .groupByKey(Grouped.with(Serdes.String(), Serdes.String()))
                .aggregate(
                        Topologia::sequestroEpisodioVazio,
                        Topologia::acumularEpisodioSequestro,
                        Materialized.with(Serdes.String(), Serdes.String()))
                .toStream()
                .filter((chave, estado) -> ler(estado).path("confirmado").asBoolean());

        KStream<String, String> intervalosDefesa = ramos.get("d3-defesa")
                .groupByKey(Grouped.with(Serdes.String(), Serdes.String()))
                .aggregate(
                        Topologia::defesaEpisodioVazio,
                        Topologia::acumularEpisodioDefesa,
                        Materialized.with(Serdes.String(), Serdes.String()))
                .toStream();

        // 3. KStream-KStream Windowed Join avaliando a Algebra de Intervalos de Allen
        KStream<String, String> mitigacoes = intervalosSequestro
                .join(
                        intervalosDefesa,
                        Topologia::avaliarMitigacaoAllen,
                        JoinWindows.ofTimeDifferenceWithNoGrace(JANELA_JOIN_MITIGACAO),
                        StreamJoined.with(Serdes.String(), Serdes.String(), Serdes.String()))
                .filter((chave, valor) -> valor != null)
                .selectKey((chave, valor) -> {
                    JsonNode m = ler(valor);
                    return m.path("prefixo_base").asText() + "|"
                            + m.path("fase").asText() + "|"
                            + m.path("estrategia").asText();
                })
                .processValues(() -> new FiltroCooldown(STORE_DEDUP_D3, JANELA_JOIN_MITIGACAO.toMillis()), STORE_DEDUP_D3)
                .filter((chave, valor) -> valor != null)
                .selectKey((chave, valor) -> ler(valor).path("prefixo").asText());

        return enriquecerCampoAsn(
                enriquecerCampoAsn(mitigacoes, tabelaAsn, "as_suspeito", "nome_as_suspeito"),
                tabelaAsn, "as_legitimo", "nome_as_legitimo");
    }

    private static boolean ehEventoDeAtaqueOuRetirada(JsonNode e) {
        String tipo = e.path("tipo").asText();
        if ("retirada".equals(tipo)) {
            return true;
        }
        if (!"anuncio".equals(tipo) || e.path("origem_as").isNull()) {
            return false;
        }
        long origem = e.path("origem_as").asLong();
        return !pertenceALegitimas(origem, e.path("origens_legitimas"));
    }

    private static boolean ehEventoDeDefesaLegitima(JsonNode e) {
        if (!"anuncio".equals(e.path("tipo").asText()) || e.path("origem_as").isNull()) {
            return false;
        }
        long origem = e.path("origem_as").asLong();
        String prefixo = e.path("prefixo").asText();
        String base = e.path("prefixo_base").asText();
        return pertenceALegitimas(origem, e.path("origens_legitimas"))
                && PrefixoIp.ehMaisEspecifico(prefixo, base);
    }

    private static boolean pertenceALegitimas(long origem, JsonNode origensLegitimas) {
        for (JsonNode n : origensLegitimas) {
            if (n.asLong() == origem) {
                return true;
            }
        }
        return false;
    }

    private static String sequestroEpisodioVazio() {
        ObjectNode vazio = MAPPER.createObjectNode();
        vazio.putArray("coletores");
        vazio.put("confirmado", false);
        vazio.put("encerrado", false);
        vazio.put("inicio_ms", Long.MAX_VALUE);
        vazio.put("fim_ms", 0L);
        return vazio.toString();
    }

    private static String acumularEpisodioSequestro(String prefixoBase, String eventoJson, String acumuladoJson) {
        JsonNode e = ler(eventoJson);
        ObjectNode estado = (ObjectNode) ler(acumuladoJson);
        long tsMs = tempoMs(e);
        String tipo = e.path("tipo").asText();

        estado.put("prefixo_base", prefixoBase);
        if (e.has("as_legitimo")) {
            estado.set("as_legitimo", e.get("as_legitimo"));
        }

        if ("anuncio".equals(tipo)) {
            ArrayNode coletores = (ArrayNode) estado.get("coletores");
            String coletor = e.path("coletor").asText();
            boolean inedito = true;
            for (JsonNode c : coletores) {
                if (c.asText().equals(coletor)) {
                    inedito = false;
                    break;
                }
            }
            if (inedito) {
                coletores.add(coletor);
            }
            estado.put("prefixo_alvo", e.path("prefixo").asText());
            estado.put("as_suspeito", e.path("origem_as").asLong());
            estado.put("inicio_ms", Math.min(estado.path("inicio_ms").asLong(Long.MAX_VALUE), tsMs));
            estado.put("fim_ms", Math.max(estado.path("fim_ms").asLong(0L), tsMs));
            if (coletores.size() >= MIN_COLETORES) {
                estado.put("confirmado", true);
            }
            // Se um anuncio ilegal volta apos retirada, o sequestro ainda esta ativo
            estado.put("encerrado", false);
        } else if ("retirada".equals(tipo) && estado.path("confirmado").asBoolean()) {
            String alvo = estado.path("prefixo_alvo").asText("");
            if (alvo.equals(e.path("prefixo").asText())) {
                estado.put("fim_ms", Math.max(estado.path("fim_ms").asLong(0L), tsMs));
                estado.put("encerrado", true);
            }
        }
        return estado.toString();
    }

    private static String defesaEpisodioVazio() {
        ObjectNode vazio = MAPPER.createObjectNode();
        vazio.putArray("prefixos_defesa");
        vazio.put("inicio_ms", Long.MAX_VALUE);
        vazio.put("fim_ms", 0L);
        vazio.put("tem_desagregacao", false);
        vazio.put("maior_tamanho", 0);
        return vazio.toString();
    }

    private static String acumularEpisodioDefesa(String prefixoBase, String eventoJson, String acumuladoJson) {
        JsonNode e = ler(eventoJson);
        ObjectNode estado = (ObjectNode) ler(acumuladoJson);
        long tsMs = tempoMs(e);
        String prefixo = e.path("prefixo").asText();
        int tam = PrefixoIp.tamanhoPrefixo(prefixo);
        int tetoInternet = prefixo.contains(":") ? 48 : 24;

        estado.put("prefixo_base", prefixoBase);
        estado.put("ultimo_prefixo", prefixo);
        estado.put("inicio_ms", Math.min(estado.path("inicio_ms").asLong(Long.MAX_VALUE), tsMs));
        estado.put("fim_ms", Math.max(estado.path("fim_ms").asLong(0L), tsMs));

        ArrayNode prefixos = (ArrayNode) estado.get("prefixos_defesa");
        boolean novo = true;
        for (JsonNode p : prefixos) {
            if (p.asText().equals(prefixo)) {
                novo = false;
                break;
            }
        }
        if (novo) {
            prefixos.add(prefixo);
        }

        int maior = Math.max(estado.path("maior_tamanho").asInt(0), tam);
        estado.put("maior_tamanho", maior);
        if (tam > tetoInternet) {
            estado.put("tem_desagregacao", true);
        }
        return estado.toString();
    }

    private static String avaliarMitigacaoAllen(String ataqueJson, String defesaJson) {
        JsonNode ataque = ler(ataqueJson);
        JsonNode defesa = ler(defesaJson);

        if (!ataque.path("confirmado").asBoolean()) {
            return null;
        }
        long sIni = ataque.path("inicio_ms").asLong(Long.MAX_VALUE);
        long sFim = ataque.path("fim_ms").asLong(0L);
        long dIni = defesa.path("inicio_ms").asLong(Long.MAX_VALUE);
        long dFim = defesa.path("fim_ms").asLong(0L);
        if (sIni > sFim || dIni > dFim) {
            return null;
        }

        Intervalo intervaloSequestro = new Intervalo(sIni, sFim);
        Intervalo intervaloDefesa = new Intervalo(dIni, dFim);
        RelacaoAllen relacao = RelacaoAllen.entre(intervaloSequestro, intervaloDefesa);

        boolean encerrado = ataque.path("encerrado").asBoolean();
        boolean temDesagregacao = defesa.path("tem_desagregacao").asBoolean();

        String fase;
        String estrategia = temDesagregacao ? "desagregacao_subprefixo" : "equiparacao_prefixo";
        if (encerrado && relacao == RelacaoAllen.OVERLAPS) {
            fase = "sequestro_neutralizado";
        } else if (!encerrado && relacao.haIntersecaoTemporal()) {
            fase = "defesa_ativa";
        } else {
            return null;
        }

        ObjectNode out = MAPPER.createObjectNode();
        out.put("tipo", "mitigacao_sequestro");
        out.put("prefixo", temDesagregacao && "defesa_ativa".equals(fase)
                ? defesa.path("ultimo_prefixo").asText()
                : ataque.path("prefixo_alvo").asText());
        out.put("prefixo_alvo", ataque.path("prefixo_alvo").asText());
        out.put("prefixo_base", ataque.path("prefixo_base").asText());
        out.set("as_legitimo", ataque.get("as_legitimo"));
        out.put("as_suspeito", ataque.path("as_suspeito").asLong());
        out.put("fase", fase);
        out.put("estrategia", estrategia);
        out.set("prefixos_defesa", defesa.get("prefixos_defesa"));
        out.put("relacao_allen", relacao.name());
        out.put("relacao_defesa_vs_sequestro", relacao.inversa().name());
        out.set("intervalo_sequestro", jsonIntervalo(intervaloSequestro));
        out.set("intervalo_defesa", jsonIntervalo(intervaloDefesa));
        out.put("timestamp", BigDecimal.valueOf(Math.max(sFim, dFim), 3));
        return out.toString();
    }

    // ------------------------------------------------------------ D4 (SessionWindows + Allen)

    private static KStream<String, String> convergenciaPathHunting(
            KStream<String, String> updates,
            GlobalKTable<String, String> tabelaAsn) {

        KStream<String, String> hunting = updates
                .mapValues(Topologia::anotarSaltosDistintos)
                .selectKey((chave, evento) -> {
                    JsonNode e = ler(evento);
                    return e.path("prefixo").asText() + "|" + e.path("peer_as").asText();
                })
                .groupByKey(Grouped.with(Serdes.String(), Serdes.String()))
                .windowedBy(SessionWindows.ofInactivityGapWithNoGrace(LACUNA_SESSAO_HUNTING))
                .aggregate(
                        Topologia::huntingVazio,
                        Topologia::acumularHunting,
                        Topologia::mesclarHunting,
                        Materialized.with(Serdes.String(), Serdes.String()))
                .toStream()
                .filter((janela, acumulado) -> acumulado != null && ler(acumulado).path("emitir").asBoolean())
                .map(Topologia::montarPathHunting);

        return enriquecerCampoAsn(hunting, tabelaAsn, "peer_as", "nome_peer_as");
    }

    private static String anotarSaltosDistintos(String eventoJson) {
        ObjectNode e = (ObjectNode) ler(eventoJson);
        if ("anuncio".equals(e.path("tipo").asText())) {
            e.put("saltos_distintos", contarSaltosSemPrepending(e.path("as_path")));
        }
        return e.toString();
    }

    private static String huntingVazio() {
        ObjectNode vazio = MAPPER.createObjectNode();
        vazio.putArray("sequencia_tamanhos");
        vazio.putArray("caminhos_observados");
        vazio.put("inicio_hunting_ms", Long.MAX_VALUE);
        vazio.put("fim_hunting_ms", 0L);
        vazio.put("retirada_ms", -1L);
        vazio.put("emitido", false);
        vazio.put("emitir", false);
        return vazio.toString();
    }

    private static String acumularHunting(String chave, String eventoJson, String acumuladoJson) {
        JsonNode e = ler(eventoJson);
        ObjectNode estado = (ObjectNode) ler(acumuladoJson);
        long tsMs = tempoMs(e);
        String tipo = e.path("tipo").asText();

        estado.put("prefixo", e.path("prefixo").asText());
        estado.put("peer_as", e.path("peer_as").asLong());
        estado.put("emitir", false);

        ArrayNode tamanhos = (ArrayNode) estado.get("sequencia_tamanhos");
        ArrayNode caminhos = (ArrayNode) estado.get("caminhos_observados");

        if ("anuncio".equals(tipo)) {
            int saltos = e.path("saltos_distintos").asInt(0);
            if (saltos <= 0) {
                return estado.toString();
            }
            if (!e.path("origem_as").isNull()) {
                estado.put("origem_as", e.path("origem_as").asLong());
            }
            int ultimo = tamanhos.isEmpty() ? 0 : tamanhos.get(tamanhos.size() - 1).asInt();
            if (saltos > ultimo) {
                tamanhos.add(saltos);
                caminhos.add(e.path("as_path").deepCopy());
                estado.put("inicio_hunting_ms",
                        Math.min(estado.path("inicio_hunting_ms").asLong(Long.MAX_VALUE), tsMs));
                estado.put("fim_hunting_ms", Math.max(estado.path("fim_hunting_ms").asLong(0L), tsMs));
            } else if (saltos < ultimo && !estado.path("emitido").asBoolean()) {
                // Rota encurtou (convergiu para caminho melhor): reinicia contagem a partir deste patamar
                tamanhos.removeAll();
                caminhos.removeAll();
                tamanhos.add(saltos);
                caminhos.add(e.path("as_path").deepCopy());
                estado.put("inicio_hunting_ms", tsMs);
                estado.put("fim_hunting_ms", tsMs);
            }
        } else if ("retirada".equals(tipo)
                && !estado.path("emitido").asBoolean()
                && tamanhos.size() >= MIN_PATAMARES_HUNTING) {
            long hIni = estado.path("inicio_hunting_ms").asLong(Long.MAX_VALUE);
            long hFim = estado.path("fim_hunting_ms").asLong(0L);
            if (hIni <= hFim && tsMs >= hFim) {
                Intervalo iHunting = new Intervalo(hIni, hFim);
                Intervalo iQueda = Intervalo.pontual(tsMs);
                RelacaoAllen rel = RelacaoAllen.entreComTolerancia(iHunting, iQueda, TOLERANCIA_MEETS_MS);
                if (rel == RelacaoAllen.MEETS || rel == RelacaoAllen.BEFORE || rel == RelacaoAllen.EQUALS) {
                    estado.put("retirada_ms", tsMs);
                    estado.put("relacao_allen", rel.name());
                    estado.put("emitir", true);
                    estado.put("emitido", true);
                }
            }
        }
        return estado.toString();
    }

    private static String mesclarHunting(String chave, String esquerdaJson, String direitaJson) {
        JsonNode esq = ler(esquerdaJson);
        JsonNode dir = ler(direitaJson);
        if (dir.path("emitido").asBoolean()) {
            return direitaJson;
        }
        if (esq.path("emitido").asBoolean()) {
            return esquerdaJson;
        }
        return dir.path("sequencia_tamanhos").size() >= esq.path("sequencia_tamanhos").size()
                ? direitaJson
                : esquerdaJson;
    }

    private static KeyValue<String, String> montarPathHunting(Windowed<String> janela, String acumulado) {
        JsonNode estado = ler(acumulado);
        Intervalo iHunting = new Intervalo(
                estado.path("inicio_hunting_ms").asLong(),
                estado.path("fim_hunting_ms").asLong());
        Intervalo iQueda = Intervalo.pontual(estado.path("retirada_ms").asLong());

        ObjectNode d = MAPPER.createObjectNode();
        d.put("tipo", "convergencia_path_hunting");
        d.put("prefixo", estado.path("prefixo").asText());
        d.put("peer_as", estado.path("peer_as").asLong());
        if (estado.has("origem_as")) {
            d.put("origem_as", estado.path("origem_as").asLong());
        }
        d.set("sequencia_tamanhos", estado.get("sequencia_tamanhos"));
        d.set("caminhos_observados", estado.get("caminhos_observados"));
        d.put("relacao_allen", estado.path("relacao_allen").asText());
        d.set("intervalo_hunting", jsonIntervalo(iHunting));
        d.set("intervalo_queda", jsonIntervalo(iQueda));
        datarJanela(d, janela);
        d.put("timestamp", iQueda.fimSegundos());
        return KeyValue.pair(estado.path("prefixo").asText(), d.toString());
    }

    // ------------------------------------------------------------ D5 (flatMap + SlidingWindows + Allen)

    private static KStream<String, String> instabilidadeTransito(
            KStream<String, String> rotasInstaveis,
            GlobalKTable<String, String> tabelaAsn) {

        KStream<String, String> porTransito = rotasInstaveis.flatMap((chave, valor) -> {
            JsonNode r = ler(valor);
            List<KeyValue<String, String>> expandidos = new ArrayList<>();
            for (JsonNode asnNode : r.path("as_transito")) {
                String asnKey = String.valueOf(asnNode.asLong());
                ObjectNode item = MAPPER.createObjectNode();
                item.put("as_transito", asnNode.asLong());
                item.put("prefixo", r.path("prefixo").asText());
                item.set("intervalo", r.path("intervalo"));
                item.put("timestamp", r.path("timestamp").asDouble());
                expandidos.add(KeyValue.pair(asnKey, item.toString()));
            }
            return expandidos;
        });

        KStream<String, String> sistemicas = porTransito
                .groupByKey(Grouped.with(Serdes.String(), Serdes.String()))
                .windowedBy(SlidingWindows.ofTimeDifferenceWithNoGrace(JANELA))
                .aggregate(
                        Topologia::transitoVazio,
                        Topologia::acumularTransito,
                        Materialized.with(Serdes.String(), Serdes.String()))
                .toStream()
                .filter((janela, acumulado) -> ler(acumulado).path("emitir").asBoolean())
                .map((janela, acumulado) -> KeyValue.pair(
                        janela.key(),
                        montarInstabilidadeTransito(janela, acumulado)))
                .processValues(() -> new FiltroCooldown(STORE_DEDUP_D5, JANELA.toMillis()), STORE_DEDUP_D5)
                .filter((chave, valor) -> valor != null)
                .selectKey((chave, valor) -> "AS" + chave);

        return enriquecerCampoAsn(sistemicas, tabelaAsn, "as_transito", "nome_as_transito");
    }

    private static String transitoVazio() {
        ObjectNode vazio = MAPPER.createObjectNode();
        vazio.putObject("intervalos_prefixos");
        vazio.put("emitido", false);
        vazio.put("emitir", false);
        return vazio.toString();
    }

    private static String acumularTransito(String asnChave, String itemJson, String acumuladoJson) {
        JsonNode item = ler(itemJson);
        ObjectNode estado = (ObjectNode) ler(acumuladoJson);
        ObjectNode mapa = (ObjectNode) estado.get("intervalos_prefixos");

        String prefixo = item.path("prefixo").asText();
        long iniMs = Math.round(item.path("intervalo").path("inicio").asDouble() * 1000.0);
        long fimMs = Math.round(item.path("intervalo").path("fim").asDouble() * 1000.0);
        Intervalo novo = new Intervalo(iniMs, Math.max(iniMs, fimMs));

        if (mapa.has(prefixo)) {
            JsonNode existente = mapa.get(prefixo);
            Intervalo anterior = new Intervalo(
                    existente.path("inicio_ms").asLong(),
                    existente.path("fim_ms").asLong());
            novo = anterior.unir(novo);
        }
        ObjectNode entrada = MAPPER.createObjectNode();
        entrada.put("inicio_ms", novo.inicioMs());
        entrada.put("fim_ms", novo.fimMs());
        mapa.set(prefixo, entrada);

        estado.put("as_transito", item.path("as_transito").asLong());
        estado.put("ultimo_ts_ms", Math.max(estado.path("ultimo_ts_ms").asLong(0L), novo.fimMs()));

        // Busca clique de >= MIN_PREFIXOS_TRANSITO com intersecao temporal (Teorema de Helly + Allen)
        List<Map.Entry<String, Intervalo>> clique = encontrarCliqueSobreposto(mapa);
        boolean emitir = !estado.path("emitido").asBoolean() && clique.size() >= MIN_PREFIXOS_TRANSITO;
        estado.put("emitir", emitir);
        if (emitir) {
            estado.put("emitido", true);
            ArrayNode afetados = estado.putArray("prefixos_afetados");
            ObjectNode intervalosClique = estado.putObject("intervalos_clique");
            for (Map.Entry<String, Intervalo> entry : clique) {
                afetados.add(entry.getKey());
                intervalosClique.set(entry.getKey(), jsonIntervalo(entry.getValue()));
            }
            estado.put("relacao_allen", escolherRelacaoRepresentativa(clique).name());
        }
        return estado.toString();
    }

    private static List<Map.Entry<String, Intervalo>> encontrarCliqueSobreposto(ObjectNode mapa) {
        Map<String, Intervalo> todos = new LinkedHashMap<>();
        Iterator<Map.Entry<String, JsonNode>> it = mapa.fields();
        while (it.hasNext()) {
            Map.Entry<String, JsonNode> e = it.next();
            todos.put(e.getKey(), new Intervalo(
                    e.getValue().path("inicio_ms").asLong(),
                    e.getValue().path("fim_ms").asLong()));
        }

        List<Map.Entry<String, Intervalo>> melhor = List.of();
        for (Intervalo candidato : todos.values()) {
            long ponto = candidato.inicioMs();
            List<Map.Entry<String, Intervalo>> ativos = new ArrayList<>();
            for (Map.Entry<String, Intervalo> entry : todos.entrySet()) {
                Intervalo iv = entry.getValue();
                if (iv.inicioMs() <= ponto && ponto <= iv.fimMs()) {
                    ativos.add(entry);
                }
            }
            if (ativos.size() > melhor.size()) {
                melhor = ativos;
            }
        }
        melhor.sort(Comparator.comparing(Map.Entry::getKey));
        return melhor;
    }

    private static RelacaoAllen escolherRelacaoRepresentativa(List<Map.Entry<String, Intervalo>> clique) {
        RelacaoAllen escolhida = RelacaoAllen.EQUALS;
        for (int i = 0; i < clique.size(); i++) {
            for (int j = i + 1; j < clique.size(); j++) {
                RelacaoAllen r = RelacaoAllen.entre(clique.get(i).getValue(), clique.get(j).getValue());
                if (r == RelacaoAllen.OVERLAPS || r == RelacaoAllen.OVERLAPPED_BY) {
                    return RelacaoAllen.OVERLAPS;
                }
                if (r.haIntersecaoTemporal() && r != RelacaoAllen.EQUALS) {
                    escolhida = r;
                }
            }
        }
        return escolhida;
    }

    private static String montarInstabilidadeTransito(Windowed<String> janela, String acumulado) {
        JsonNode estado = ler(acumulado);
        long asn = estado.path("as_transito").asLong();
        ObjectNode d = MAPPER.createObjectNode();
        d.put("tipo", "instabilidade_transito");
        d.put("prefixo", "transito:AS" + asn);
        d.put("as_transito", asn);
        d.set("prefixos_afetados", estado.get("prefixos_afetados"));
        d.set("intervalos_prefixos", estado.get("intervalos_clique"));
        d.put("relacao_allen", estado.path("relacao_allen").asText());
        datarJanela(d, janela);
        d.put("timestamp", BigDecimal.valueOf(estado.path("ultimo_ts_ms").asLong(), 3));
        return d.toString();
    }

    // --------------------------------------------------------- Enriquecimento GlobalKTable (bgp.asn)

    private static KStream<String, String> enriquecerCampoAsn(
            KStream<String, String> fluxo,
            GlobalKTable<String, String> tabelaAsn,
            String campoAsn,
            String campoDestino) {

        return fluxo.leftJoin(
                tabelaAsn,
                (chave, valor) -> chaveAsnParaJoin(ler(valor).path(campoAsn)),
                (valor, infoAsnJson) -> {
                    ObjectNode no = (ObjectNode) ler(valor);
                    JsonNode campo = no.path(campoAsn);
                    if (infoAsnJson != null) {
                        JsonNode info = ler(infoAsnJson);
                        no.put(campoDestino, info.path("nome").asText() + " (" + info.path("pais").asText("??") + ")");
                    } else if (campo.isIntegralNumber()) {
                        no.put(campoDestino, "AS" + campo.asLong());
                    }
                    return no.toString();
                });
    }

    private static String chaveAsnParaJoin(JsonNode campoAsn) {
        if (campoAsn != null && campoAsn.isIntegralNumber()) {
            return String.valueOf(campoAsn.asLong());
        }
        if (campoAsn != null && campoAsn.isArray() && !campoAsn.isEmpty()) {
            return String.valueOf(campoAsn.get(0).asLong());
        }
        return "";
    }

    // --------------------------------------------------------- Processadores de apoio

    /**
     * Consulta o GlobalStore de {@code bgp.rib} subindo a cadeia de supernets (ex.: /25 -> /24 -> /22).
     * Retorna null para eventos fora dos prefixos monitorados na RIB.
     */
    static final class EnriquecedorRib implements FixedKeyProcessor<String, String, String> {
        private FixedKeyProcessorContext<String, String> context;
        private ReadOnlyKeyValueStore<String, ?> ribStore;

        @Override
        public void init(FixedKeyProcessorContext<String, String> context) {
            this.context = context;
            this.ribStore = context.getStateStore(STORE_RIB);
        }

        @Override
        public void process(FixedKeyRecord<String, String> record) {
            JsonNode evento = ler(record.value());
            String prefixo = evento.path("prefixo").asText("");
            if (prefixo.isEmpty() || ribStore == null) {
                return;
            }
            for (String supernet : PrefixoIp.supernets(prefixo)) {
                Object bruto = ribStore.get(supernet);
                if (bruto != null) {
                    String ribJson = bruto instanceof ValueAndTimestamp<?> vt
                            ? (String) vt.value()
                            : (String) bruto;
                    JsonNode rib = ler(ribJson);
                    ObjectNode enriquecido = (ObjectNode) evento;
                    enriquecido.put("prefixo_base", supernet);
                    enriquecido.set("as_legitimo", rib.get("as_legitimo"));
                    enriquecido.set("origens_legitimas", rib.get("origens_legitimas"));
                    context.forward(record.withValue(enriquecido.toString()));
                    return;
                }
            }
        }
    }

    /**
     * Garante emissao unica por chave dentro de um intervalo de cooldown no tempo do evento,
     * evitando duplicatas geradas por multiplas janelas deslizantes ou multiplas tuplas de join.
     */
    static final class FiltroCooldown implements FixedKeyProcessor<String, String, String> {
        private final String storeName;
        private final long cooldownMs;
        private FixedKeyProcessorContext<String, String> context;
        private KeyValueStore<String, Long> store;

        FiltroCooldown(String storeName, long cooldownMs) {
            this.storeName = storeName;
            this.cooldownMs = cooldownMs;
        }

        @Override
        public void init(FixedKeyProcessorContext<String, String> context) {
            this.context = context;
            this.store = context.getStateStore(storeName);
        }

        @Override
        public void process(FixedKeyRecord<String, String> record) {
            long ts = record.timestamp();
            Long anterior = store.get(record.key());
            if (anterior == null || (ts - anterior) >= cooldownMs) {
                store.put(record.key(), ts);
                context.forward(record);
            }
        }
    }

    // --------------------------------------------------------- Utilidades puras

    static List<Long> extrairAsnsTransito(JsonNode asPath) {
        List<Long> semPrepending = colapsarPrepending(asPath);
        if (semPrepending.size() < 3) {
            return List.of();
        }
        return new ArrayList<>(new LinkedHashSet<>(semPrepending.subList(1, semPrepending.size() - 1)));
    }

    static int contarSaltosSemPrepending(JsonNode asPath) {
        return colapsarPrepending(asPath).size();
    }

    private static List<Long> colapsarPrepending(JsonNode asPath) {
        List<Long> limpo = new ArrayList<>();
        if (asPath == null || !asPath.isArray()) {
            return limpo;
        }
        Long anterior = null;
        for (JsonNode n : asPath) {
            if (n.isIntegralNumber()) {
                long asn = n.asLong();
                if (anterior == null || anterior != asn) {
                    limpo.add(asn);
                    anterior = asn;
                }
            }
        }
        return limpo;
    }

    private static ObjectNode jsonIntervalo(Intervalo intervalo) {
        ObjectNode o = MAPPER.createObjectNode();
        o.put("inicio", intervalo.inicioSegundos());
        o.put("fim", intervalo.fimSegundos());
        return o;
    }

    private static long tempoMs(JsonNode json) {
        return Math.round(json.path("timestamp").asDouble() * 1000.0);
    }

    private static void datarJanela(ObjectNode d, Windowed<String> janela) {
        d.put("janela_inicio", BigDecimal.valueOf(janela.window().startTime().toEpochMilli(), 3));
        d.put("janela_fim", BigDecimal.valueOf(janela.window().endTime().toEpochMilli(), 3));
    }

    static JsonNode ler(String json) {
        try {
            return MAPPER.readTree(json);
        } catch (com.fasterxml.jackson.core.JsonProcessingException e) {
            throw new IllegalArgumentException("JSON invalido no topico: " + json, e);
        }
    }

    /**
     * O tempo da janela vem do campo {@code timestamp} do evento (segundos com fracao), nunca do
     * relogio de parede. Sem isso o replay de 2008 cairia todo numa janela de "agora".
     */
    static final class TempoDoEvento implements TimestampExtractor {
        @Override
        public long extract(ConsumerRecord<Object, Object> registro, long tempoAnterior) {
            Object valor = registro.value();
            if (valor instanceof String json) {
                JsonNode t = ler(json).path("timestamp");
                if (t.isNumber()) {
                    return Math.round(t.asDouble() * 1000.0);
                }
            }
            return tempoAnterior >= 0 ? tempoAnterior : registro.timestamp();
        }
    }
}
