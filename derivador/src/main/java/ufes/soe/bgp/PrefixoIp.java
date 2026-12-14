package ufes.soe.bgp;

import java.net.InetAddress;
import java.net.UnknownHostException;
import java.util.ArrayList;
import java.util.List;

/**
 * Utilitario puro de enderecamento CIDR IPv4/IPv6 usando apenas a biblioteca padrao do Java.
 *
 * <p>Permite subir a cadeia de supernets (ex.: {@code 208.65.153.128/25 -> /24 -> /23 -> /22})
 * para consultar o {@code GlobalStore} do topico compactado {@code bgp.rib} em O(32) / O(128)
 * buscas locais, produzindo enderecos IPv6 canonicos (RFC 5952) identicos ao modulo
 * {@code ipaddress} do Python.
 */
public final class PrefixoIp {

    private PrefixoIp() {
    }

    public static int tamanhoPrefixo(String cidr) {
        int barra = cidr.indexOf('/');
        if (barra < 0) {
            throw new IllegalArgumentException("CIDR sem barra: " + cidr);
        }
        return Integer.parseInt(cidr.substring(barra + 1));
    }

    public static boolean ehMaisEspecifico(String candidato, String base) {
        return tamanhoPrefixo(candidato) > tamanhoPrefixo(base);
    }

    public static List<String> supernets(String cidr) {
        int barra = cidr.indexOf('/');
        if (barra < 0) {
            throw new IllegalArgumentException("CIDR invalido: " + cidr);
        }
        String ipTexto = cidr.substring(0, barra);
        int tamanho = Integer.parseInt(cidr.substring(barra + 1));
        byte[] bytes;
        try {
            bytes = InetAddress.getByName(ipTexto).getAddress();
        } catch (UnknownHostException e) {
            throw new IllegalArgumentException("IP invalido em CIDR: " + cidr, e);
        }

        List<String> resultado = new ArrayList<>(tamanho + 1);
        for (int len = tamanho; len >= 0; len--) {
            byte[] mascarado = aplicarMascara(bytes, len);
            String endereco = bytes.length == 4
                    ? formatarIpv4(mascarado)
                    : formatarIpv6Canonico(mascarado);
            resultado.add(endereco + "/" + len);
        }
        return resultado;
    }

    private static byte[] aplicarMascara(byte[] origem, int bits) {
        byte[] copia = new byte[origem.length];
        int bytesCheios = bits / 8;
        int restoBits = bits % 8;
        System.arraycopy(origem, 0, copia, 0, bytesCheios);
        if (restoBits > 0 && bytesCheios < copia.length) {
            int mascara = (0xFF << (8 - restoBits)) & 0xFF;
            copia[bytesCheios] = (byte) (origem[bytesCheios] & mascara);
        }
        return copia;
    }

    private static String formatarIpv4(byte[] b) {
        return (b[0] & 0xFF) + "." + (b[1] & 0xFF) + "." + (b[2] & 0xFF) + "." + (b[3] & 0xFF);
    }

    /** Compressao canonica RFC 5952 (maior sequencia de grupos zero >= 2 vira "::"). */
    private static String formatarIpv6Canonico(byte[] b) {
        int[] grupos = new int[8];
        for (int i = 0; i < 8; i++) {
            grupos[i] = ((b[2 * i] & 0xFF) << 8) | (b[2 * i + 1] & 0xFF);
        }

        int melhorIni = -1;
        int melhorTam = 0;
        int atualIni = -1;
        for (int i = 0; i < 8; i++) {
            if (grupos[i] == 0) {
                if (atualIni < 0) {
                    atualIni = i;
                }
                int tam = i - atualIni + 1;
                if (tam > melhorTam) {
                    melhorIni = atualIni;
                    melhorTam = tam;
                }
            } else {
                atualIni = -1;
            }
        }
        if (melhorTam < 2) {
            melhorIni = -1;
            melhorTam = 0;
        }

        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < 8; ) {
            if (i == melhorIni) {
                sb.append("::");
                i += melhorTam;
                continue;
            }
            if (i > 0 && i != melhorIni + melhorTam) {
                sb.append(':');
            }
            sb.append(Integer.toHexString(grupos[i]));
            i++;
        }
        return sb.toString();
    }
}
