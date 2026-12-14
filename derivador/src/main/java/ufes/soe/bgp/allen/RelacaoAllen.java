package ufes.soe.bgp.allen;

/**
 * As 13 relacoes mutuamente exclusivas e exaustivas da Algebra de Intervalos de James F. Allen (1983).
 *
 * <p>Usada pela topologia Kafka Streams para inferir situacoes compostas sobre intervalos reais:
 * <ul>
 *   <li>{@code D3 (mitigacao_sequestro)}: defesa ocorre {@code DURING}/{@code CONTAINS} um sequestro
 *       ativo e o neutraliza quando o sequestro {@code OVERLAPS} a defesa e encerra primeiro.</li>
 *   <li>{@code D4 (convergencia_path_hunting)}: alongamento de caminho {@code MEETS}/{@code BEFORE}
 *       a retirada da rota.</li>
 *   <li>{@code D5 (instabilidade_transito)}: multiplos prefixos no mesmo AS de transito sofrem
 *       flapping em intervalos com intersecao temporal ({@code OVERLAPS}/{@code DURING}/{@code EQUALS}).</li>
 * </ul>
 */
public enum RelacaoAllen {
    BEFORE,
    AFTER,
    MEETS,
    MET_BY,
    OVERLAPS,
    OVERLAPPED_BY,
    STARTS,
    STARTED_BY,
    DURING,
    CONTAINS,
    FINISHES,
    FINISHED_BY,
    EQUALS;

    public static RelacaoAllen entre(Intervalo a, Intervalo b) {
        return entreComTolerancia(a, b, 0L);
    }

    /**
     * Calcula a relacao de Allen entre {@code a} e {@code b}.
     *
     * <p>Quando {@code epsilonMs > 0}, intervalos disjuntos separados por no maximo {@code epsilonMs}
     * sao classificados como {@code MEETS}/{@code MET_BY}, modelando latencia de propagacao BGP
     * entre o fim de uma situacao e o inicio imediato da seguinte.
     */
    public static RelacaoAllen entreComTolerancia(Intervalo a, Intervalo b, long epsilonMs) {
        if (epsilonMs < 0) {
            throw new IllegalArgumentException("epsilonMs deve ser >= 0");
        }
        long a1 = a.inicioMs();
        long a2 = a.fimMs();
        long b1 = b.inicioMs();
        long b2 = b.fimMs();

        if (a1 == b1 && a2 == b2) {
            return EQUALS;
        }
        if (a1 == b1) {
            return a2 < b2 ? STARTS : STARTED_BY;
        }
        // Adjacencia exata ou dentro da tolerancia (a termina onde b comeca, com a iniciando antes)
        if (a2 <= b1 && a1 < b1) {
            return (b1 - a2) <= epsilonMs ? MEETS : BEFORE;
        }
        if (b2 <= a1 && b1 < a1) {
            return (a1 - b2) <= epsilonMs ? MET_BY : AFTER;
        }
        if (a2 == b2) {
            return a1 > b1 ? FINISHES : FINISHED_BY;
        }
        if (a1 > b1 && a2 < b2) {
            return DURING;
        }
        if (a1 < b1 && a2 > b2) {
            return CONTAINS;
        }
        if (a1 < b1) {
            return OVERLAPS;
        }
        return OVERLAPPED_BY;
    }

    public RelacaoAllen inversa() {
        return switch (this) {
            case BEFORE -> AFTER;
            case AFTER -> BEFORE;
            case MEETS -> MET_BY;
            case MET_BY -> MEETS;
            case OVERLAPS -> OVERLAPPED_BY;
            case OVERLAPPED_BY -> OVERLAPS;
            case STARTS -> STARTED_BY;
            case STARTED_BY -> STARTS;
            case DURING -> CONTAINS;
            case CONTAINS -> DURING;
            case FINISHES -> FINISHED_BY;
            case FINISHED_BY -> FINISHES;
            case EQUALS -> EQUALS;
        };
    }

    /** Verdadeiro quando os dois intervalos compartilham sobreposicao real no tempo. */
    public boolean haIntersecaoTemporal() {
        return this != BEFORE && this != AFTER && this != MEETS && this != MET_BY;
    }
}
