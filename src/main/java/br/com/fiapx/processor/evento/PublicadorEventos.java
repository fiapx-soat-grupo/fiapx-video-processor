package br.com.fiapx.processor.evento;

import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import br.com.fiapx.processor.config.ProcessorProperties;
import tools.jackson.databind.json.JsonMapper;

/**
 * Publica no topico de eventos com a chave = videoId: todos os eventos de um video caem na mesma
 * particao e chegam em ordem (iniciado antes de processado).
 * <p>
 * O envio espera a confirmacao do broker ({@code acks=all}). So depois disso o listener termina e
 * o offset da mensagem de entrada e confirmado: se o pod cair antes, a mensagem e reprocessada.
 */
@Component
public class PublicadorEventos {

    private static final Logger log = LoggerFactory.getLogger(PublicadorEventos.class);
    private static final long TIMEOUT_SEGUNDOS = 10;

    private final KafkaTemplate<String, String> kafka;
    private final JsonMapper json;
    private final String topicoEventos;

    public PublicadorEventos(KafkaTemplate<String, String> kafka, JsonMapper json, ProcessorProperties propriedades) {
        this.kafka = kafka;
        this.json = json;
        this.topicoEventos = propriedades.topicos().eventos();
    }

    public void publicar(EventoVideo evento) {
        String payload = json.writeValueAsString(evento);
        try {
            kafka.send(topicoEventos, evento.videoId().toString(), payload).get(TIMEOUT_SEGUNDOS, TimeUnit.SECONDS);
            log.info("evento_publicado tipo={} videoId={} eventId={}", evento.tipo(), evento.videoId(), evento.eventId());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new PublicacaoException("Publicacao interrompida", e);
        } catch (ExecutionException | TimeoutException e) {
            throw new PublicacaoException("Falha ao publicar " + evento.tipo() + " do video " + evento.videoId(), e);
        }
    }
}
