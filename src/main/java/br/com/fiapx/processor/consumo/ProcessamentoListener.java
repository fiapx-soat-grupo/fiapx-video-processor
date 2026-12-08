package br.com.fiapx.processor.consumo;

import java.nio.charset.StandardCharsets;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import br.com.fiapx.processor.evento.EventoVideo;
import br.com.fiapx.processor.evento.MotivoFalha;
import br.com.fiapx.processor.evento.PublicadorEventos;
import br.com.fiapx.processor.evento.TiposEvento;
import br.com.fiapx.processor.processamento.ErroDefinitivoException;
import br.com.fiapx.processor.processamento.ProcessadorDeVideo;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.json.JsonMapper;

/**
 * Consome {@code video.processamento.solicitado}.
 * <p>
 * O caminho de cada mensagem (configurado em {@code KafkaConfig}):
 * <pre>
 * solicitado ──falha temporaria──► solicitado-retry-0 ──► -retry-1 ──► -retry-2 ──► solicitado-dlt
 *      └──────falha definitiva (ErroDefinitivoException)─────────────────────────────┘
 * </pre>
 * As esperas entre tentativas acontecem nos topicos de retry, sem bloquear a particao principal:
 * um video com problema no S3 nao atrasa os outros.
 * <p>
 * O offset so e confirmado quando este metodo termina (ack-mode RECORD, sem auto commit). Se o pod
 * cair no meio de um video, a mensagem volta para outro consumidor do grupo.
 */
@Component("processamentoListener")
public class ProcessamentoListener {

    private static final Logger log = LoggerFactory.getLogger(ProcessamentoListener.class);
    /** Cabecalhos que o Spring Kafka grava na mensagem ao mandar para o -dlt. */
    static final String CABECALHO_EXCECAO = "kafka_dlt-exception-fqcn";
    static final String CABECALHO_CAUSA = "kafka_dlt-exception-cause-fqcn";
    static final String CABECALHO_MENSAGEM = "kafka_dlt-exception-message";
    private static final int TAMANHO_MAXIMO_ERRO = 500;

    private final ProcessadorDeVideo processador;
    private final PublicadorEventos publicador;
    private final JsonMapper json;

    public ProcessamentoListener(ProcessadorDeVideo processador, PublicadorEventos publicador, JsonMapper json) {
        this.processador = processador;
        this.publicador = publicador;
        this.json = json;
    }

    @KafkaListener(id = "video-processor", topics = "${fiapx.topicos.solicitado}")
    public void processar(ConsumerRecord<String, String> mensagem) {
        EventoVideo solicitado = ler(mensagem.value());
        log.info("processamento_recebido videoId={} eventId={} topico={} particao={} offset={}",
                solicitado.videoId(), solicitado.eventId(), mensagem.topic(), mensagem.partition(), mensagem.offset());
        processador.processar(solicitado);
    }

    /**
     * Chamado para cada mensagem que chega ao -dlt (registrado em {@code KafkaConfig}). Publica
     * {@code VideoProcessamentoFalhou}: a API marca o video como ERRO e o notification avisa o usuario.
     * A mensagem continua no -dlt para analise e reprocessamento.
     */
    public void tratarDlt(ConsumerRecord<String, String> mensagem) {
        String erro = limitar(cabecalho(mensagem, CABECALHO_MENSAGEM));
        MotivoFalha motivo = falhaDefinitiva(mensagem) ? MotivoFalha.DEFINITIVO : MotivoFalha.TENTATIVAS_ESGOTADAS;
        EventoVideo solicitado;
        try {
            solicitado = ler(mensagem.value());
        } catch (EventoInvalidoException e) {
            // Sem videoId nao ha quem avisar: a mensagem fica no -dlt para analise manual.
            log.error("dlt_mensagem_invalida particao={} offset={} erro={}", mensagem.partition(), mensagem.offset(), erro);
            return;
        }
        log.warn("dlt_recebido videoId={} motivo={} erro={}", solicitado.videoId(), motivo, erro);
        publicador.publicar(solicitado.falhou(erro, motivo, "video-processor"));
    }

    private EventoVideo ler(String payload) {
        if (payload == null || payload.isBlank()) {
            throw new EventoInvalidoException("Mensagem vazia");
        }
        EventoVideo evento;
        try {
            evento = json.readValue(payload, EventoVideo.class);
        } catch (JacksonException e) {
            throw new EventoInvalidoException("Mensagem nao e um JSON valido: " + e.getOriginalMessage(), e);
        }
        if (!TiposEvento.SOLICITADO.equals(evento.tipo()) || evento.videoId() == null || evento.objetoVideo() == null) {
            throw new EventoInvalidoException("Esperado " + TiposEvento.SOLICITADO + " com videoId e objetoVideo");
        }
        return evento;
    }

    /** A excecao original (ou a causa dela) e uma {@link ErroDefinitivoException}? */
    private static boolean falhaDefinitiva(ConsumerRecord<String, String> mensagem) {
        return ehDefinitiva(cabecalho(mensagem, CABECALHO_EXCECAO)) || ehDefinitiva(cabecalho(mensagem, CABECALHO_CAUSA));
    }

    private static boolean ehDefinitiva(String nomeClasse) {
        if (nomeClasse == null) {
            return false;
        }
        try {
            return ErroDefinitivoException.class.isAssignableFrom(Class.forName(nomeClasse));
        } catch (ClassNotFoundException e) {
            return false;
        }
    }

    private static String cabecalho(ConsumerRecord<String, String> mensagem, String nome) {
        Header cabecalho = mensagem.headers().lastHeader(nome);
        return cabecalho == null ? null : new String(cabecalho.value(), StandardCharsets.UTF_8);
    }

    private static String limitar(String texto) {
        if (texto == null) {
            return "Falha no processamento";
        }
        return texto.length() > TAMANHO_MAXIMO_ERRO ? texto.substring(0, TAMANHO_MAXIMO_ERRO) : texto;
    }
}
