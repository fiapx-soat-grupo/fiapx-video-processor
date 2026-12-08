package br.com.fiapx.processor.armazenamento;

/** S3 indisponivel ou recusou a operacao. Falha temporaria: a mensagem e retentada. */
public class ArmazenamentoException extends RuntimeException {

    public ArmazenamentoException(String mensagem, Throwable causa) {
        super(mensagem, causa);
    }
}
