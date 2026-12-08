package br.com.fiapx.processor.evento;

/** Kafka nao confirmou a publicacao. Falha temporaria: a mensagem de entrada e retentada. */
public class PublicacaoException extends RuntimeException {

    public PublicacaoException(String mensagem, Throwable causa) {
        super(mensagem, causa);
    }
}
