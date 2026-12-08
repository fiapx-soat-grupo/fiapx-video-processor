package br.com.fiapx.processor.processamento;

/**
 * Falha de ambiente ao processar (ffmpeg nao executou, disco). Temporaria: a mensagem e retentada.
 */
public class ProcessamentoException extends RuntimeException {

    public ProcessamentoException(String mensagem, Throwable causa) {
        super(mensagem, causa);
    }
}
