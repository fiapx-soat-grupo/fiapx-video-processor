package br.com.fiapx.processor.processamento;

/**
 * Falha em que tentar de novo nao adianta (video corrompido, mensagem invalida). Configurada como
 * nao retentavel: a mensagem vai direto para o topico -dlt, sem passar pelos topicos de retry.
 */
public class ErroDefinitivoException extends RuntimeException {

    public ErroDefinitivoException(String mensagem) {
        super(mensagem);
    }

    public ErroDefinitivoException(String mensagem, Throwable causa) {
        super(mensagem, causa);
    }
}
