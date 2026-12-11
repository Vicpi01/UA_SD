import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/*
Cliente de la API REST de CENTRAL. Las lecturas son libres; las escrituras llevan la cabecera X-API-Key.
*/
final class ApiCentral {
    private final HttpClient cliente = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();
    private final String base;
    private final String clave;

    ApiCentral(String base, String clave) {
        this.base = base.endsWith("/") ? base.substring(0, base.length() - 1) : base;
        this.clave = clave;
    }

    // GET /api/estaciones -> una lista con los datos de cada estación (id, ubicacion, estado, alerta, alertaMotivo...)
    List<Map<String, String>> estaciones() throws IOException {
        String cuerpo = enviar("GET", "/api/estaciones", null);
        List<Map<String, String>> lista = new ArrayList<>();
        for (String objeto : Json.objetos(cuerpo)) lista.add(Json.plano(objeto));
        return lista;
    }

    // PUT /api/estaciones/{id}/clima: solo se muestra en el panel, no cambia el estado de la estación.
    void clima(String id, String ciudad, Clima c) throws IOException {
        enviar("PUT", ruta(id, "clima"), String.format(Locale.US,
                "{\"ciudad\":\"%s\",\"temp\":%.1f,\"lluvia\":%b}", Json.escapar(ciudad), c.temp(), c.lluvia()));
    }

    // PUT /api/estaciones/{id}/alerta: CENTRAL decide cómo reaccionar según el estado de la estación.
    void activarAlerta(String id, String motivo, String ciudad) throws IOException {
        enviar("PUT", ruta(id, "alerta"), "{\"motivo\":\"" + Json.escapar(motivo) + "\",\"ciudad\":\"" + Json.escapar(ciudad) + "\"}");
    }

    // DELETE /api/estaciones/{id}/alerta: CENTRAL reactiva solo las estaciones bloqueadas por clima.
    void cancelarAlerta(String id) throws IOException {
        enviar("DELETE", ruta(id, "alerta"), null);
    }

    private static String ruta(String id, String recurso) {
        return "/api/estaciones/" + URLEncoder.encode(id, StandardCharsets.UTF_8) + "/" + recurso;
    }

    private String enviar(String metodo, String ruta, String cuerpo) throws IOException {
        try {
            HttpRequest.Builder b = HttpRequest.newBuilder(URI.create(base + ruta)).timeout(Duration.ofSeconds(8));
            if (!clave.isEmpty()) b.header("X-API-Key", clave);
            if (cuerpo != null) {
                b.header("Content-Type", "application/json; charset=utf-8");
                b.method(metodo, HttpRequest.BodyPublishers.ofString(cuerpo, StandardCharsets.UTF_8));
            } else {
                b.method(metodo, HttpRequest.BodyPublishers.noBody());
            }
            HttpResponse<String> r = cliente.send(b.build(), HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
            if (r.statusCode() >= 400) throw new IOException(metodo + " " + ruta + " -> HTTP " + r.statusCode() + " " + r.body());
            return r.body();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("petición interrumpida");
        }
    }
}
