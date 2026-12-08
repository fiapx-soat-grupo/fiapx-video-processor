package br.com.fiapx.processor.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafkaRetryTopic;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.retrytopic.RetryTopicConfiguration;
import org.springframework.kafka.retrytopic.RetryTopicConfigurationBuilder;

import br.com.fiapx.processor.processamento.ErroDefinitivoException;

/**
 * Topicos e estrategia de retry.
 * <p>
 * Os {@link NewTopic} criam os topicos principais quando ainda nao existem (ambiente local). No
 * Kubernetes eles sao declarados como codigo no Strimzi ({@code fiapx-infra/k8s/kafka}) e aqui nada
 * muda.
 */
@Configuration
@EnableKafkaRetryTopic
public class KafkaConfig {

    @Bean
    NewTopic topicoSolicitado(ProcessorProperties propriedades) {
        return TopicBuilder.name(propriedades.topicos().solicitado())
                .partitions(propriedades.topicos().particoes())
                .build();
    }

    @Bean
    NewTopic topicoEventos(ProcessorProperties propriedades) {
        return TopicBuilder.name(propriedades.topicos().eventos())
                .partitions(propriedades.topicos().particoes())
                .build();
    }

    /**
     * Retry nao bloqueante com espera exponencial (padrao: 10 s, 30 s, 90 s) e DLT no fim.
     * {@link ErroDefinitivoException} (e subclasses) nao e retentada: vai direto para o -dlt.
     */
    @Bean
    RetryTopicConfiguration retryDoProcessamento(KafkaTemplate<String, String> kafka, ProcessorProperties propriedades) {
        ProcessorProperties.Retry retry = propriedades.retry();
        return RetryTopicConfigurationBuilder.newInstance()
                .includeTopic(propriedades.topicos().solicitado())
                .maxAttempts(retry.tentativas())
                .exponentialBackoff(retry.intervaloInicialMs(), retry.multiplicador(), retry.intervaloMaximoMs())
                .notRetryOn(ErroDefinitivoException.class)
                .traversingCauses()
                .autoCreateTopicsWith(propriedades.topicos().particoes(), (short) 1)
                .dltHandlerMethod("processamentoListener", "tratarDlt")
                .create(kafka);
    }
}
