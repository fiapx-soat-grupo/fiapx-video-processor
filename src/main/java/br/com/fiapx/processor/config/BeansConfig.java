package br.com.fiapx.processor.config;

import java.net.URI;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import br.com.fiapx.processor.processamento.CompactadorZip;
import br.com.fiapx.processor.processamento.ExtratorDeFrames;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.S3ClientBuilder;

/** Beans das classes que nao dependem do Spring (ffmpeg, zip) e do cliente do S3. */
@Configuration
public class BeansConfig {

    @Bean
    ExtratorDeFrames extratorDeFrames(ProcessorProperties propriedades) {
        return new ExtratorDeFrames(propriedades.processamento().ffmpeg(), propriedades.processamento().framesPorSegundo());
    }

    @Bean
    CompactadorZip compactadorZip() {
        return new CompactadorZip();
    }

    /**
     * Credenciais pela cadeia padrao da AWS (variaveis AWS_ACCESS_KEY_ID e AWS_SECRET_ACCESS_KEY,
     * ou a role do pod). Com {@code endpoint} preenchido, aponta para o MinIO.
     */
    @Bean
    S3Client s3Client(ProcessorProperties propriedades) {
        ProcessorProperties.Armazenamento config = propriedades.armazenamento();
        S3ClientBuilder builder = S3Client.builder().region(Region.of(config.regiao()));
        if (config.endpoint() != null && !config.endpoint().isBlank()) {
            builder.endpointOverride(URI.create(config.endpoint())).forcePathStyle(true);
        }
        return builder.build();
    }
}
