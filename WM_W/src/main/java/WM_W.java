import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/*
WM_W consulta OpenWeather y comunica el tiempo a CENTRAL usando su API REST.
La variable CIUDADES relaciona cada estación con la ciudad que debe consultar.
*/
public class WM_W {
    private static final HttpClient CLIENTE = HttpClient.newHttpClient();
    private static String URL_CENTRAL;
    private static String CLAVE_API_CENTRAL;
    private static String CLAVE_OPENWEATHER;
    private static int INTERVALO_SEGUNDOS;
    private static double TEMPERATURA_MINIMA;
    private static double TEMPERATURA_MAXIMA;
    private static Map<String, String> CIUDADES_POR_ESTACION;

    static class Clima {
        final String ciudad;
        final String descripcion;
        final double temperatura;
        final boolean lluvia;

        Clima(String ciudad, String descripcion, double temperatura, boolean lluvia) {
            this.ciudad = ciudad;
            this.descripcion = descripcion;
            this.temperatura = temperatura;
            this.lluvia = lluvia;
        }
    }

    public static void main(String[] args) {
        try {
            cargarConfiguracion();
            System.out.println("WM_W iniciado para " + CIUDADES_POR_ESTACION.size() + " estaciones");
            while (true) {
                actualizarTodasLasCiudades();
                Thread.sleep(INTERVALO_SEGUNDOS * 1000L);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            System.out.println("WM_W detenido");
        } catch (Exception e) {
            System.out.println("WM_W no pudo iniciarse: " + e.getMessage());
        }
    }

    private static void cargarConfiguracion() {
        URL_CENTRAL = System.getenv().getOrDefault("CENTRAL_URL", "http://localhost:8080");
        CLAVE_API_CENTRAL = variableObligatoria("API_KEY");
        CLAVE_OPENWEATHER = variableObligatoria("OPENWEATHER_API_KEY");
        INTERVALO_SEGUNDOS = enteroConfigurado("INTERVALO_SEGUNDOS", 600);
        TEMPERATURA_MINIMA = decimalConfigurado("TEMPERATURA_MINIMA", 0.0);
        TEMPERATURA_MAXIMA = decimalConfigurado("TEMPERATURA_MAXIMA", 40.0);
        CIUDADES_POR_ESTACION = leerCiudades(variableObligatoria("CIUDADES"));

        if (!URL_CENTRAL.startsWith("http://") && !URL_CENTRAL.startsWith("https://")) {
            throw new IllegalArgumentException("CENTRAL_URL debe comenzar por http:// o https://");
        }
        if (INTERVALO_SEGUNDOS < 60) {
            throw new IllegalArgumentException("INTERVALO_SEGUNDOS debe ser 60 o mayor");
        }
        if (TEMPERATURA_MINIMA >= TEMPERATURA_MAXIMA) {
            throw new IllegalArgumentException("TEMPERATURA_MINIMA debe ser menor que TEMPERATURA_MAXIMA");
        }
    }

    private static String variableObligatoria(String nombre) {
        String valor = System.getenv().getOrDefault(nombre, "").trim();
        if (valor.isEmpty()) {
            throw new IllegalArgumentException("Falta configurar la variable " + nombre);
        }
        return valor;
    }

    private static int enteroConfigurado(String nombre, int valorPorDefecto) {
        String valor = System.getenv().getOrDefault(nombre, "").trim();
        if (valor.isEmpty()) {
            return valorPorDefecto;
        }
        return Integer.parseInt(valor);
    }

    private static double decimalConfigurado(String nombre, double valorPorDefecto) {
        String valor = System.getenv().getOrDefault(nombre, "").trim();
        if (valor.isEmpty()) {
            return valorPorDefecto;
        }
        return Double.parseDouble(valor);
    }

    private static Map<String, String> leerCiudades(String configuracion) {
        Map<String, String> resultado = new LinkedHashMap<>();
        String[] asignaciones = configuracion.split(";");
        for (String asignacion : asignaciones) {
            String[] campos = asignacion.split(":", 2);
            if (campos.length != 2) {
                throw new IllegalArgumentException("CIUDADES debe tener formato WS-01:Alicante,ES;WS-02:Elche,ES");
            }

            String id = campos[0].trim();
            String ciudad = campos[1].trim();
            if (!id.matches("[A-Za-z0-9_-]{1,48}") || ciudad.isEmpty()) {
                throw new IllegalArgumentException("Hay un ID o una ciudad no válida en CIUDADES");
            }
            if (resultado.containsKey(id)) {
                throw new IllegalArgumentException("El ID " + id + " aparece más de una vez en CIUDADES");
            }
            resultado.put(id, ciudad);
        }

        if (resultado.isEmpty()) {
            throw new IllegalArgumentException("CIUDADES debe contener al menos una estación");
        }
        return resultado;
    }

    private static void actualizarTodasLasCiudades() {
        Set<String> ciudadesUnicas = new LinkedHashSet<>(CIUDADES_POR_ESTACION.values());
        for (String ciudad : ciudadesUnicas) {
            try {
                Clima clima = consultarOpenWeather(ciudad);
                for (Map.Entry<String, String> estacion : CIUDADES_POR_ESTACION.entrySet()) {
                    if (estacion.getValue().equals(ciudad)) {
                        actualizarEstacion(estacion.getKey(), clima);
                    }
                }
            } catch (Exception e) {
                System.out.println("No se pudo actualizar el clima de " + ciudad + ": " + e.getMessage());
            }
        }
    }

    private static Clima consultarOpenWeather(String ciudad) throws IOException, InterruptedException {
        String ciudadCodificada = URLEncoder.encode(ciudad, StandardCharsets.UTF_8);
        String direccion = "https://api.openweathermap.org/data/2.5/weather?q=" + ciudadCodificada
                + "&appid=" + URLEncoder.encode(CLAVE_OPENWEATHER, StandardCharsets.UTF_8)
                + "&units=metric&lang=es";
        HttpRequest peticion = HttpRequest.newBuilder()
                .uri(URI.create(direccion))
                .timeout(Duration.ofSeconds(15))
                .GET()
                .build();

        HttpResponse<String> respuesta;
        try {
            respuesta = CLIENTE.send(peticion, HttpResponse.BodyHandlers.ofString());
        } catch (IOException e) {
            throw new IOException("no se pudo conectar con OpenWeather");
        }
        if (respuesta.statusCode() != 200) {
            throw new IOException("OpenWeather respondió HTTP " + respuesta.statusCode());
        }

        String json = respuesta.body();
        String temperaturaTexto = leerCampo(json, "temp");
        String condicion = leerCampo(json, "main");
        String descripcion = leerCampo(json, "description");
        if (temperaturaTexto == null || condicion == null) {
            throw new IOException("OpenWeather devolvió una respuesta incompleta");
        }

        double temperatura = Double.parseDouble(temperaturaTexto);
        boolean lluvia = esLluvia(condicion);
        if (descripcion == null) {
            descripcion = condicion;
        }
        return new Clima(ciudad, descripcion, temperatura, lluvia);
    }

    private static boolean esLluvia(String condicion) {
        String condicionNormalizada = condicion.toLowerCase(Locale.ROOT);
        if (condicionNormalizada.equals("rain")) {
            return true;
        }
        if (condicionNormalizada.equals("drizzle")) {
            return true;
        }
        if (condicionNormalizada.equals("thunderstorm")) {
            return true;
        }
        return false;
    }

    private static String leerCampo(String json, String nombre) {
        String etiqueta = "\"" + Pattern.quote(nombre) + "\"\\s*:\\s*(?:\"([^\"]*)\"|(-?[0-9]+(?:\\.[0-9]+)?|true|false))";
        Pattern patron = Pattern.compile(etiqueta);
        Matcher coincidencia = patron.matcher(json);
        if (!coincidencia.find()) {
            return null;
        }
        if (coincidencia.group(1) != null) {
            return coincidencia.group(1);
        }
        return coincidencia.group(2);
    }

    private static void actualizarEstacion(String id, Clima clima) throws IOException, InterruptedException {
        String temperatura = String.format(Locale.US, "%.1f", clima.temperatura);
        String jsonClima = "{\"ciudad\":\"" + escaparJson(clima.ciudad) + "\",\"temp\":" + temperatura
                + ",\"lluvia\":" + clima.lluvia + "}";
        enviarPeticionCentral("PUT", "/api/estaciones/" + id + "/clima", jsonClima);

        String motivo = motivoAlerta(clima);
        if (motivo == null) {
            enviarPeticionCentral("DELETE", "/api/estaciones/" + id + "/alerta", "");
        } else {
            String jsonAlerta = "{\"motivo\":\"" + escaparJson(motivo) + "\",\"ciudad\":\""
                    + escaparJson(clima.ciudad) + "\"}";
            enviarPeticionCentral("PUT", "/api/estaciones/" + id + "/alerta", jsonAlerta);
        }

        System.out.println("Clima enviado a CENTRAL para " + id + " (" + clima.ciudad + "): "
                + temperatura + " °C, lluvia=" + clima.lluvia);
    }

    private static String motivoAlerta(Clima clima) {
        if (clima.lluvia) {
            return "lluvia: " + clima.descripcion;
        }
        if (clima.temperatura < TEMPERATURA_MINIMA) {
            return "temperatura baja: " + String.format(Locale.US, "%.1f", clima.temperatura) + " °C";
        }
        if (clima.temperatura > TEMPERATURA_MAXIMA) {
            return "temperatura alta: " + String.format(Locale.US, "%.1f", clima.temperatura) + " °C";
        }
        return null;
    }

    private static void enviarPeticionCentral(String metodo, String ruta, String cuerpo)
            throws IOException, InterruptedException {
        String url = URL_CENTRAL;
        if (url.endsWith("/")) {
            url = url.substring(0, url.length() - 1);
        }
        HttpRequest.Builder constructor = HttpRequest.newBuilder()
                .uri(URI.create(url + ruta))
                .timeout(Duration.ofSeconds(10))
                .header("X-API-Key", CLAVE_API_CENTRAL)
                .header("Content-Type", "application/json; charset=utf-8");

        if (metodo.equals("PUT")) {
            constructor.PUT(HttpRequest.BodyPublishers.ofString(cuerpo, StandardCharsets.UTF_8));
        } else {
            constructor.DELETE();
        }

        HttpResponse<String> respuesta;
        try {
            respuesta = CLIENTE.send(constructor.build(), HttpResponse.BodyHandlers.ofString());
        } catch (IOException e) {
            throw new IOException("no se pudo conectar con CENTRAL");
        }
        if (respuesta.statusCode() != 200) {
            throw new IOException("CENTRAL respondió HTTP " + respuesta.statusCode() + " en " + ruta);
        }
    }

    private static String escaparJson(String texto) {
        return texto.replace("\\", "\\\\").replace("\"", "\\\"");
    }
}
