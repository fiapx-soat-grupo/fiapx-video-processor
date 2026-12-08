package br.com.fiapx.processor;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;

/**
 * Worker do FIAP X: consome {@code video.processamento.solicitado}, extrai os frames com o
 * ffmpeg, gera o zip, guarda no S3 e publica o resultado em {@code video.processamento.eventos}.
 */
@SpringBootApplication
@ConfigurationPropertiesScan
public class VideoProcessorApplication {

    public static void main(String[] args) {
        SpringApplication.run(VideoProcessorApplication.class, args);
    }
}
