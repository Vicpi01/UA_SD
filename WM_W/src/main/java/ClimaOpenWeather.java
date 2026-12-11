import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/*
Clima desde OpenWeather (necesita clave en OPENWEATHER_KEY). Se usa solo si esa variable está definida.
*/
final class ClimaOpenWeather implements ProveedorClima {
    private static final Pattern TEMPERATURA = Pattern.compile("\"temp\"\\s*:\\s*(-?[0-9.]+)");
    private static final Pattern LLUVIA = Pattern.compile("\"main\"\\s*:\\s*\"(Rain|Drizzle|Thunderstorm)\"|\"rain\"\\s*:\\s*\\{");

    private final HttpClient cliente = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();
    private final String url;
    private final String clave;

    ClimaOpenWeather(String url, String clave) {
        this.url = url.endsWith("/") ? url.substring(0, url.length() - 1) : url;
        this.clave = clave;
    }

    @Override
    public Clima consultar(String ciudad) throws IOException {
        try {
            String destino = url + "/data/2.5/weather?units=metric&q=" + URLEncoder.encode(ciudad, StandardCharsets.UTF_8)
                    + "&appid=" + URLEncoder.encode(clave, StandardCharsets.UTF_8);
            HttpRequest peticion = HttpRequest.newBuilder(URI.create(destino)).timeout(Duration.ofSeconds(8)).GET().build();
            HttpResponse<String> r = cliente.send(peticion, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
            if (r.statusCode() != 200) throw new IOException("OpenWeather respondió " + r.statusCode());
            Matcher t = TEMPERATURA.matcher(r.body());
            if (!t.find()) throw new IOException("respuesta sin temperatura para " + ciudad);
            return new Clima(Double.parseDouble(t.group(1)), LLUVIA.matcher(r.body()).find());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("consulta de clima interrumpida");
        }
    }
}
