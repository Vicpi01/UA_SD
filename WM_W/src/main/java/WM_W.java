import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalTime;
import java.time.format.DateTimeFormatter;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/*
WM_W: módulo del clima. Cada cierto tiempo consulta el clima de la ciudad de cada estación, se lo cuenta a CENTRAL
por su API REST y, si hay peligro (helada o lluvia), le pide que active una alerta.

  - Helada: temperatura por debajo de UMBRAL_HELADA (por defecto 0 °C).
  - Lluvia: el proveedor indica precipitación.

CENTRAL decide qué hacer con la alerta: una estación libre se bloquea al momento; una que está regando termina el
riego y después se bloquea. Cuando el peligro pasa, WM_W cancela SOLO las alertas que él mismo creó (su motivo
empieza por "CLIMA: "), de modo que nunca desbloquea una estación bloqueada a mano por un operario.

Las ciudades se pueden cambiar EN CALIENTE, sin reiniciar nada:
  - Menú de consola:  "WS-01 Madrid" (asigna Madrid a WS-01), "todas Oslo", "ver", "ayuda".
  - Fichero (CIUDADES_FICHERO, por defecto ciudades.txt): líneas "WS-01=Madrid". Se vuelve a leer cuando cambia.
Al cambiar una ciudad, en el siguiente ciclo (4 s) se recalcula el clima de esa estación y se activa o cancela la alerta.

Variables de entorno (todas opcionales salvo OPENWEATHER_KEY y, para escribir, API_KEY):
  OPENWEATHER_KEY   clave gratuita de OpenWeather (Current weather data). Sin ella se usa Open-Meteo, solo para pruebas.
  CENTRAL_API_URL   dirección de CENTRAL (por defecto http://localhost:8080; también el primer argumento)
  API_KEY           clave de la API de CENTRAL (cabecera X-API-Key)
  CIUDADES          ciudad inicial de cada estación:  WS-01=Alicante;WS-02=Madrid
  CIUDADES_FICHERO  fichero de ciudades que se relee al cambiar (por defecto ciudades.txt)
  CIUDAD_DEFECTO    ciudad para las estaciones sin asignar (por defecto Alicante)
  INTERVALO_S       segundos entre consultas (por defecto 4, como pide el enunciado)
  UMBRAL_HELADA     temperatura (°C) por debajo de la cual hay alerta (por defecto 0)
Argumento opcional: --una-vez  (hace un solo ciclo y termina; útil para probar)
*/
public class WM_W {
    static final String PREFIJO_MOTIVO = "CLIMA: ";
    private static final DateTimeFormatter HORA = DateTimeFormatter.ofPattern("HH:mm:ss");

    private final ApiCentral api;
    private final ProveedorClima proveedor;
    private final Map<String, String> ciudades;
    private final double umbralHelada;

    private volatile String ciudadDefecto;
    private Path ficheroCiudades;
    private long ficheroVisto = -1;

    WM_W(ApiCentral api, ProveedorClima proveedor, Map<String, String> ciudades, String ciudadDefecto, double umbralHelada) {
        this.api = api;
        this.proveedor = proveedor;
        this.ciudades = new ConcurrentHashMap<>(ciudades);   // se modifica desde el menú mientras corre el ciclo
        this.ciudadDefecto = ciudadDefecto;
        this.umbralHelada = umbralHelada;
    }

    void usarFichero(Path f) { this.ficheroCiudades = f; }

    // Relee el fichero de ciudades solo si ha cambiado desde la última vez.
    void recargarFichero() {
        if (ficheroCiudades == null || !Files.isRegularFile(ficheroCiudades)) return;
        try {
            long marca = Files.getLastModifiedTime(ficheroCiudades).toMillis();
            if (marca == ficheroVisto) return;
            ficheroVisto = marca;
            Map<String, String> leidas = leerCiudades(String.join(";", Files.readAllLines(ficheroCiudades, StandardCharsets.UTF_8)));
            ciudades.putAll(leidas);
            log("fichero " + ficheroCiudades + " leído: " + leidas);
        } catch (IOException e) {
            log("No se pudo leer " + ficheroCiudades + ": " + motivo(e));
        }
    }

    // Menú de consola: permite cambiar la ciudad de una estación sin reiniciar nada.
    void menu(String linea) {
        String l = linea.trim();
        if (l.isEmpty()) return;
        if (l.equalsIgnoreCase("ver")) { log("ciudades: " + ciudades + " (resto: " + ciudadDefecto + ")"); return; }
        if (l.equalsIgnoreCase("ayuda")) { ayuda(); return; }
        String[] p = l.split("\\s+", 2);
        if (p.length < 2) { log("Orden no entendida. Escribe 'ayuda'."); return; }
        if (p[0].equalsIgnoreCase("todas")) {
            ciudadDefecto = p[1].trim();
            ciudades.replaceAll((k, v) -> p[1].trim());
            log("todas las estaciones pasan a " + p[1].trim());
        } else {
            ciudades.put(p[0].toUpperCase(), p[1].trim());
            log(p[0].toUpperCase() + " pasa a " + p[1].trim());
        }
    }

    static void ayuda() {
        System.out.println("Menú WM_W:  <WS-xx> <ciudad>  cambia la ciudad de una estación (ej.: WS-01 Madrid)\n"
                + "            todas <ciudad>    pone esa ciudad a todas\n"
                + "            ver               muestra las ciudades actuales\n"
                + "            ayuda             esta ayuda");
    }

    // Devuelve el motivo de la alerta, o null si el clima no es peligroso.
    String peligro(Clima c) {
        if (c.temp() < umbralHelada) return PREFIJO_MOTIVO + "temperatura " + c.temp() + " C";
        if (c.lluvia()) return PREFIJO_MOTIVO + "lluvia";
        return null;
    }

    String ciudadDe(String idEstacion) {
        return ciudades.getOrDefault(idEstacion, ciudadDefecto);
    }

    // Un ciclo completo. Devuelve cuántas llamadas a la API ha hecho con éxito (para las pruebas).
    int ciclo() {
        recargarFichero();
        int hechas = 0;
        java.util.List<Map<String, String>> estaciones;
        try {
            estaciones = api.estaciones();
        } catch (IOException e) {
            log("No se pudo leer la lista de estaciones de CENTRAL: " + motivo(e));
            return 0;
        }
        Map<String, Clima> delCiclo = new HashMap<>();      // una sola consulta de clima por ciudad y ciclo
        Map<String, String> fallos = new HashMap<>();
        for (Map<String, String> est : estaciones) {
            String id = est.get("id");
            if (id == null) continue;
            String ciudad = ciudadDe(id);
            Clima clima = delCiclo.get(ciudad);
            if (clima == null && !fallos.containsKey(ciudad)) {
                try {
                    clima = proveedor.consultar(ciudad);
                    delCiclo.put(ciudad, clima);
                } catch (IOException e) {
                    fallos.put(ciudad, motivo(e));
                    log("Sin clima para " + ciudad + ": " + motivo(e));
                }
            }
            if (clima == null) continue;                     // sin datos: no se toca nada (no se cancelan alertas a ciegas)

            try {
                api.clima(id, ciudad, clima);
                hechas++;
                String motivo = peligro(clima);
                boolean alerta = "true".equals(est.get("alerta"));
                String motivoActual = est.get("alertaMotivo");
                if (motivo != null && !alerta) {
                    api.activarAlerta(id, motivo, ciudad);
                    hechas++;
                    log(id + " (" + ciudad + "): alerta activada -> " + motivo);
                } else if (motivo == null && alerta && motivoActual != null && motivoActual.startsWith(PREFIJO_MOTIVO)) {
                    api.cancelarAlerta(id);
                    hechas++;
                    log(id + " (" + ciudad + "): alerta cancelada, el clima vuelve a ser seguro");
                }
            } catch (IOException e) {
                log(id + ": error al hablar con CENTRAL: " + motivo(e));
            }
        }
        return hechas;
    }

    // Algunos errores de red (por ejemplo ConnectException) no traen mensaje: se muestra al menos su tipo.
    static String motivo(Exception e) {
        return e.getMessage() != null ? e.getMessage() : e.getClass().getSimpleName();
    }

    static void log(String texto) {
        System.out.println("[" + LocalTime.now().format(HORA) + "] WM_W " + texto);
    }

    static Map<String, String> leerCiudades(String texto) {
        Map<String, String> mapa = new HashMap<>();
        if (texto == null) return mapa;
        for (String par : texto.split(";")) {
            String[] kv = par.split("=", 2);
            if (kv.length == 2 && !kv[0].isBlank() && !kv[1].isBlank()) mapa.put(kv[0].trim(), kv[1].trim());
        }
        return mapa;
    }

    public static void main(String[] args) throws Exception {
        boolean unaVez = false;
        String url = System.getenv().getOrDefault("CENTRAL_API_URL", "http://localhost:8080");
        for (String a : args) {
            if (a.equals("--una-vez")) unaVez = true;
            else if (a.startsWith("http")) url = a;
        }
        String clave = System.getenv().getOrDefault("API_KEY", "");
        long intervalo = Long.parseLong(System.getenv().getOrDefault("INTERVALO_S", "4"));
        double umbral = Double.parseDouble(System.getenv().getOrDefault("UMBRAL_HELADA", "0"));
        String defecto = System.getenv().getOrDefault("CIUDAD_DEFECTO", "Alicante");
        Map<String, String> ciudades = leerCiudades(System.getenv("CIUDADES"));

        String claveOw = System.getenv("OPENWEATHER_KEY");
        ProveedorClima proveedor;
        if (claveOw != null && !claveOw.isBlank()) {
            proveedor = new ClimaOpenWeather(System.getenv().getOrDefault("OPENWEATHER_URL", "https://api.openweathermap.org"), claveOw);
        } else {
            log("AVISO: falta OPENWEATHER_KEY, se usa Open-Meteo (solo para pruebas; el enunciado pide OpenWeather)");
            proveedor = new ClimaOpenMeteo(
                    System.getenv().getOrDefault("OPEN_METEO_GEO_URL", "https://geocoding-api.open-meteo.com"),
                    System.getenv().getOrDefault("OPEN_METEO_URL", "https://api.open-meteo.com"));
        }

        WM_W w = new WM_W(new ApiCentral(url, clave), proveedor, ciudades, defecto, umbral);
        w.usarFichero(Path.of(System.getenv().getOrDefault("CIUDADES_FICHERO", "ciudades.txt")));
        log("iniciado: CENTRAL=" + url + ", cada " + intervalo + " s, helada por debajo de " + umbral + " C"
                + (clave.isEmpty() ? " (sin API_KEY: solo se podrá leer)" : ""));
        if (!unaVez) {
            ayuda();
            Thread consola = new Thread(() -> {
                try (BufferedReader in = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8))) {
                    String linea;
                    while ((linea = in.readLine()) != null) w.menu(linea);
                } catch (IOException ignored) { }
            }, "menu");
            consola.setDaemon(true);
            consola.start();
        }
        do {
            w.ciclo();
            if (unaVez) break;
            Thread.sleep(intervalo * 1000);
        } while (true);
    }
}
