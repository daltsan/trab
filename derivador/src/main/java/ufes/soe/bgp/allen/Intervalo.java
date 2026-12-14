package ufes.soe.bgp.allen;

import java.math.BigDecimal;

/**
 * Intervalo temporal fechado [inicioMs, fimMs] em milissegundos epoch (tempo do evento).
 *
 * <p>Modela a duracao de uma situacao BGP (sequestro ativo, contra-anuncio defensivo,
 * sessao de path hunting ou rota instavel) para avaliacao pela Algebra de Intervalos de Allen.
 */
public record Intervalo(long inicioMs, long fimMs) {

    public Intervalo {
        if (fimMs < inicioMs) {
            throw new IllegalArgumentException(
                    "fimMs (" + fimMs + ") nao pode ser anterior a inicioMs (" + inicioMs + ")");
        }
    }

    public static Intervalo pontual(long instanteMs) {
        return new Intervalo(instanteMs, instanteMs);
    }

    public Intervalo estenderAte(long instanteMs) {
        return new Intervalo(Math.min(inicioMs, instanteMs), Math.max(fimMs, instanteMs));
    }

    public Intervalo unir(Intervalo outro) {
        return new Intervalo(
                Math.min(inicioMs, outro.inicioMs),
                Math.max(fimMs, outro.fimMs));
    }

    public long duracaoMs() {
        return fimMs - inicioMs;
    }

    public BigDecimal inicioSegundos() {
        return BigDecimal.valueOf(inicioMs, 3);
    }

    public BigDecimal fimSegundos() {
        return BigDecimal.valueOf(fimMs, 3);
    }
}
