package br.com.fiapx.processor.evento;

import java.time.Instant;
import java.util.UUID;

/** Fabrica de eventos para os testes. */
public final class TestEventos {

    private TestEventos() {
    }

    public static EventoVideo solicitado(UUID videoId) {
        return new EventoVideo(UUID.randomUUID().toString(), TiposEvento.SOLICITADO, 1, Instant.now().minusSeconds(1),
                videoId, "usuario-1", "usuario@fiapx.com", "aula.mp4", "videos/" + videoId + "/original.mp4",
                null, null, null, null, null, null);
    }
}
