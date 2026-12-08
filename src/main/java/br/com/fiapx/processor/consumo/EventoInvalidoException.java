package br.com.fiapx.processor.consumo;

import br.com.fiapx.processor.processamento.ErroDefinitivoException;

/** Mensagem que nao e um {@code VideoProcessamentoSolicitado} valido. Vai direto para o -dlt. */
public class EventoInvalidoException extends ErroDefinitivoException {

    public EventoInvalidoException(String mensagem) {
        super(mensagem);
    }

    public EventoInvalidoException(String mensagem, Throwable causa) {
        super(mensagem, causa);
    }
}
