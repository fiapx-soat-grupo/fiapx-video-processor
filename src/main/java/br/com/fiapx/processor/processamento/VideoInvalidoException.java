package br.com.fiapx.processor.processamento;

/** O ffmpeg nao conseguiu ler o video ou nao gerou nenhum frame. */
public class VideoInvalidoException extends ErroDefinitivoException {

    public VideoInvalidoException(String mensagem) {
        super(mensagem);
    }
}
