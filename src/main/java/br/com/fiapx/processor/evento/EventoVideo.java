package br.com.fiapx.processor.evento;

import java.time.Instant;
import java.util.UUID;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonInclude;

/**
 * Envelope unico dos eventos de video trocados pelo Kafka. O contrato completo esta em
 * {@code fiapx-infra/docs/mensageria} (AsyncAPI). Campos que nao se aplicam ao tipo ficam nulos e
 * nao sao serializados.
 * <p>
 * Campos desconhecidos sao ignorados: um produtor pode acrescentar campo sem quebrar quem consome
 * (evolucao compativel). Mudanca incompativel exige incrementar {@code versao}.
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
@JsonIgnoreProperties(ignoreUnknown = true)
public record EventoVideo(
        String eventId,
        String tipo,
        int versao,
        Instant ocorridoEm,
        UUID videoId,
        String usuarioId,
        String emailUsuario,
        String nomeArquivo,
        String objetoVideo,
        String objetoZip,
        Integer quantidadeFrames,
        Long duracaoMs,
        String erro,
        String motivo,
        String instancia) {

    public static final int VERSAO_ATUAL = 1;

    /** Evento que o worker publica ao comecar uma tentativa de processamento. */
    public EventoVideo iniciado(String instanciaWorker) {
        return derivado(TiposEvento.INICIADO, null, null, null, null, null, instanciaWorker);
    }

    public EventoVideo processado(String chaveZip, Integer frames, Long duracao, String instanciaWorker) {
        return derivado(TiposEvento.PROCESSADO, chaveZip, frames, duracao, null, null, instanciaWorker);
    }

    public EventoVideo falhou(String mensagemErro, MotivoFalha motivoFalha, String instanciaWorker) {
        return derivado(TiposEvento.FALHOU, null, null, null, mensagemErro, motivoFalha.name(), instanciaWorker);
    }

    /** Novo evento sobre o mesmo video, com novo eventId e os dados do usuario repetidos. */
    private EventoVideo derivado(String novoTipo, String chaveZip, Integer frames, Long duracao,
                                 String mensagemErro, String motivoFalha, String instanciaWorker) {
        return new EventoVideo(UUID.randomUUID().toString(), novoTipo, VERSAO_ATUAL, Instant.now(),
                videoId, usuarioId, emailUsuario, nomeArquivo, objetoVideo, chaveZip, frames, duracao,
                mensagemErro, motivoFalha, instanciaWorker);
    }
}
