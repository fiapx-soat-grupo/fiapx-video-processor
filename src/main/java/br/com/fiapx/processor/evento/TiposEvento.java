package br.com.fiapx.processor.evento;

/** Valores do campo {@code tipo} do {@link EventoVideo}. */
public final class TiposEvento {

    /** video-api: video recebido e guardado, pronto para processar (topico solicitado). */
    public static final String SOLICITADO = "VideoProcessamentoSolicitado";
    /** worker: comecou uma tentativa (topico eventos). */
    public static final String INICIADO = "VideoProcessamentoIniciado";
    /** worker: zip gerado e guardado (topico eventos). */
    public static final String PROCESSADO = "VideoProcessado";
    /** worker: falha definitiva ou tentativas esgotadas (topico eventos). */
    public static final String FALHOU = "VideoProcessamentoFalhou";

    private TiposEvento() {
    }
}
