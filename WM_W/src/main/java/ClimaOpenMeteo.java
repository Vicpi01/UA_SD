import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/*
Clima desde Open-Meteo (gratuito, sin clave de API).
1) Convierte el nombre de la ciudad en coordenadas (se guardan para no repetir la consulta).
2) Pide la temperatura actual y la precipitación actual de esas coordenadas.
*/
final class ClimaOpenMeteo implements ProveedorClima {
    private static final Pattern LATITUD = Pattern.compile("\"latitude\"\\s*:\\s*(-?[0-9.]+)");
    private static final Pattern LONGITUD = Pattern.compile("\"longitude\"\\s*:\\s*(-?[0-9.]+)");
    private static final Pattern TEMPERATURA = Pattern.compile("\"temperature_2m\"\\s*:\\s*(-?[0-9.]+)");
    private static final Pattern PRECIPITACION = Pattern.compile("\"precipitation\"\\s*:\\s*(-?[0-9.]+)");

    private final HttpClient cliente = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();
    private final String urlGeocodificacion;
    private final String urlPrevision;
    private final Map<String, double[]> coordenadas = new ConcurrentHashMap<>();

    ClimaOpenMeteo(String urlGeocodificacion, String urlPrevision) {
        this.urlGeocodificacion = quitarBarra(urlGeocodificacion);
        this.urlPrevision = quitarBarra(urlPrevision);
    }

    @Override
    public Clima consultar(String ciudad) throws IOException {
        double[] punto = coordenadas.get(ciudad.toLowerCase(Locale.ROOT));
        if (punto == null) {
            String cuerpo = pedir(urlGeocodificacion + "/v1/search?count=1&language=es&name="
                    + URLEncoder.encode(ciudad, StandardCharsets.UTF_8));
            Matcher lat = LATITUD.matcher(cuerpo), lon = LONGITUD.matcher(cuerpo);
            if (!lat.find() || !lon.find()) throw new IOException("ciudad no encontrada: " + ciudad);
            punto = new double[] { Double.parseDouble(lat.group(1)), Double.parseDouble(lon.group(1)) };
            coordenadas.put(ciudad.toLowerCase(Locale.ROOT), punto);
        }
        String cuerpo = pedir(urlPrevision + "/v1/forecast?current=temperature_2m,precipitation&latitude="
                + punto[0] + "&longitude=" + punto[1]);
        Matcher t = TEMPERATURA.matcher(cuerpo), p = PRECIPITACION.matcher(cuerpo);
        if (!t.find()) throw new IOException("respuesta sin temperatura para " + ciudad);
        boolean lluvia = p.find() && Double.parseDouble(p.group(1)) > 0.0;
        return new Clima(Double.parseDouble(t.group(1)), lluvia);
    }

    private String pedir(String url) throws IOException {
        try {
            HttpRequest peticion = HttpRequest.newBuilder(URI.create(url)).timeout(Duration.ofSeconds(8)).GET().build();
            HttpResponse<String> r = cliente.send(peticion, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
            if (r.statusCode() != 200) throw new IOException("el servicio de clima respondió " + r.statusCode());
            return r.body();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("consulta de clima interrumpida");
        }
    }

    private static String quitarBarra(String u) { return u.endsWith("/") ? u.substring(0, u.length() - 1) : u; }
}
