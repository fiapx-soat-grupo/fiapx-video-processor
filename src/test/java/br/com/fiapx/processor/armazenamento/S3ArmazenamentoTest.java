package br.com.fiapx.processor.armazenamento;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.nio.file.Files;
import java.nio.file.Path;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.ArgumentCaptor;

import br.com.fiapx.processor.config.ProcessorProperties;
import software.amazon.awssdk.core.exception.SdkClientException;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.core.sync.ResponseTransformer;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.HeadObjectRequest;
import software.amazon.awssdk.services.s3.model.HeadObjectResponse;
import software.amazon.awssdk.services.s3.model.NoSuchKeyException;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;
import software.amazon.awssdk.services.s3.model.S3Exception;

class S3ArmazenamentoTest {

    @TempDir
    Path pasta;

    private S3Client s3;
    private S3Armazenamento armazenamento;

    @BeforeEach
    void configurar() {
        s3 = mock(S3Client.class);
        ProcessorProperties propriedades = new ProcessorProperties(null, null, null,
                new ProcessorProperties.Armazenamento("fiapx-videos", "us-east-1", ""));
        armazenamento = new S3Armazenamento(s3, propriedades);
    }

    @Test
    void existeQuandoOHeadResponde() {
        when(s3.headObject(any(HeadObjectRequest.class))).thenReturn(HeadObjectResponse.builder().build());

        assertThat(armazenamento.existe("videos/1/frames.zip")).isTrue();

        ArgumentCaptor<HeadObjectRequest> pedido = ArgumentCaptor.forClass(HeadObjectRequest.class);
        verify(s3).headObject(pedido.capture());
        assertThat(pedido.getValue().bucket()).isEqualTo("fiapx-videos");
        assertThat(pedido.getValue().key()).isEqualTo("videos/1/frames.zip");
    }

    @Test
    void naoExisteComNoSuchKeyOu404() {
        when(s3.headObject(any(HeadObjectRequest.class)))
                .thenThrow(NoSuchKeyException.builder().message("nao existe").build())
                .thenThrow(S3Exception.builder().statusCode(404).message("not found").build());

        assertThat(armazenamento.existe("a")).isFalse();
        assertThat(armazenamento.existe("b")).isFalse();
    }

    @Test
    void outrosErrosDoS3ViramArmazenamentoException() {
        when(s3.headObject(any(HeadObjectRequest.class)))
                .thenThrow(S3Exception.builder().statusCode(503).message("indisponivel").build())
                .thenThrow(SdkClientException.create("sem conexao"));

        assertThatThrownBy(() -> armazenamento.existe("a")).isInstanceOf(ArmazenamentoException.class);
        assertThatThrownBy(() -> armazenamento.existe("b")).isInstanceOf(ArmazenamentoException.class);
    }

    @Test
    @SuppressWarnings("unchecked")
    void baixaCriandoAPasta() {
        Path destino = pasta.resolve("tentativa/video.mp4");

        armazenamento.baixar("videos/1/original.mp4", destino);

        verify(s3).getObject(any(GetObjectRequest.class), any(ResponseTransformer.class));
        assertThat(Files.isDirectory(destino.getParent())).isTrue();
    }

    @Test
    @SuppressWarnings("unchecked")
    void falhaNoDownloadViraArmazenamentoException() {
        when(s3.getObject(any(GetObjectRequest.class), any(ResponseTransformer.class)))
                .thenThrow(SdkClientException.create("sem conexao"));
        Path destino = pasta.resolve("video.mp4");

        assertThatThrownBy(() -> armazenamento.baixar("x", destino))
                .isInstanceOf(ArmazenamentoException.class)
                .hasMessageContaining("baixar");
    }

    @Test
    void enviaComOContentType() throws Exception {
        Path zip = Files.writeString(pasta.resolve("frames.zip"), "zip");

        armazenamento.enviar(zip, "videos/1/frames.zip", "application/zip");

        ArgumentCaptor<PutObjectRequest> pedido = ArgumentCaptor.forClass(PutObjectRequest.class);
        verify(s3).putObject(pedido.capture(), any(RequestBody.class));
        assertThat(pedido.getValue().key()).isEqualTo("videos/1/frames.zip");
        assertThat(pedido.getValue().contentType()).isEqualTo("application/zip");
    }

    @Test
    void falhaNoEnvioViraArmazenamentoException() throws Exception {
        Path zip = Files.writeString(pasta.resolve("frames.zip"), "zip");
        when(s3.putObject(any(PutObjectRequest.class), any(RequestBody.class)))
                .thenThrow(SdkClientException.create("sem conexao"));

        assertThatThrownBy(() -> armazenamento.enviar(zip, "k", "application/zip"))
                .isInstanceOf(ArmazenamentoException.class)
                .hasMessageContaining("enviar");
    }
}
