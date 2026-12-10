import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpsConfigurator;
import com.sun.net.httpserver.HttpsServer;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Base64;
import java.util.concurrent.Executors;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import com.sun.net.httpserver.HttpServer;


/**
 * Servicio pequeño que da de alta WaterStations por HTTPS y guarda sus
 * credenciales en SQLite. CENTRAL consulta aquí la credencial al autenticar.
 */
public class WM_Registry {
    private static final String RUTA_BD = System.getenv().getOrDefault("REGISTRY_DB", "/data/registry.db");
    private static final String TOKENS_ALTA = System.getenv().getOrDefault("REGISTRY_ENROLLMENTS", "");
    private static final String TOKEN_SERVICIO = System.getenv().getOrDefault("REGISTRY_SERVICE_TOKEN", "");
    private static final String TOKEN_ADMIN = System.getenv().getOrDefault("REGISTRY_ADMIN_TOKEN", "");

    public static void main(String[] args) throws Exception {
        crearBaseDeDatos();

        int puerto = Integer.parseInt(System.getenv().getOrDefault("REGISTRY_PORT", "8443"));

        // Por defecto exige TLS. Solo con REGISTRY_TLS=false (detrás del proxy HTTPS de Railway) abre HTTP.
        boolean tls = !"false".equalsIgnoreCase(System.getenv().getOrDefault("REGISTRY_TLS", "true"));
        HttpServer servidor;
        if (tls) {
            HttpsServer https = HttpsServer.create(new InetSocketAddress("0.0.0.0", puerto), 50);
            https.setHttpsConfigurator(new HttpsConfigurator(crearContextoTLS()));
            servidor = https;
        } else {
            servidor = HttpServer.create(new InetSocketAddress("0.0.0.0", puerto), 50);
        }

        servidor.createContext("/health", WM_Registry::estado);
        servidor.createContext("/api/stations/register", WM_Registry::registrar);
        servidor.createContext("/api/stations/", WM_Registry::revocar);
        servidor.createContext("/internal/secrets/", WM_Registry::secreto);
        servidor.setExecutor(Executors.newFixedThreadPool(8));
        servidor.start();

        System.out.println("WM_Registry escuchando por " + (tls ? "HTTPS" : "HTTP") + " en el puerto " + puerto);
    }

    private static SSLContext crearContextoTLS() throws Exception {
        String ruta = System.getenv().getOrDefault("REGISTRY_KEYSTORE_PATH", "/run/secrets/registry-keystore.p12");
        String password = System.getenv().getOrDefault("REGISTRY_KEYSTORE_PASSWORD", "");

        if (password.isBlank()) {
            throw new IllegalStateException(
                    "Falta configurar REGISTRY_KEYSTORE_PASSWORD");
        }

        KeyStore keystore = KeyStore.getInstance("PKCS12");
        try (InputStream entrada = Files.newInputStream(Path.of(ruta))) {
            keystore.load(entrada, password.toCharArray());
        }

        KeyManagerFactory gestores = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
        gestores.init(keystore, password.toCharArray());

        SSLContext contexto = SSLContext.getInstance("TLS");
        contexto.init(gestores.getKeyManagers(), null, null);
        return contexto;
    }

    private static void crearBaseDeDatos() throws SQLException, IOException {
        Path ruta = Path.of(RUTA_BD);
        if (ruta.getParent() != null) {
            Files.createDirectories(ruta.getParent());
        }

        try (Connection conexion = DriverManager.getConnection("jdbc:sqlite:" + RUTA_BD); Statement sentencia = conexion.createStatement()) {
            sentencia.executeUpdate("CREATE TABLE IF NOT EXISTS estaciones (id TEXT PRIMARY KEY, ubicacion TEXT NOT NULL, secreto TEXT NOT NULL, revocada INTEGER NOT NULL DEFAULT 0, fecha_alta TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP)");
        }
    }

    private static void estado(HttpExchange exchange) throws IOException {
        if (!"GET".equals(exchange.getRequestMethod())) {
            responder(exchange, 405, "{\"error\":\"usa GET\"}");
            return;
        }
        responder(exchange, 200, "{\"status\":\"ok\"}");
    }

    /** Alta de WS. El token solo autoriza el ID al que está asociado. */
    private static void registrar(HttpExchange exchange) throws IOException {
        if (!"POST".equals(exchange.getRequestMethod())) {
            responder(exchange, 405, "{\"error\":\"usa POST\"}");
            return;
        }

        String cuerpo = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
        String id = leerCampo(cuerpo, "id");
        String ubicacion = leerCampo(cuerpo, "ubicacion");

        if (id == null || ubicacion == null || !id.matches("[A-Za-z0-9_-]{1,48}") || ubicacion.isBlank() || ubicacion.contains("#")) {
            responder(exchange, 400, "{\"error\":\"id o ubicacion no validos\"}");
            return;
        }

        if (!tokenDeAltaValido(exchange, id)) {
            responder(exchange, 401, "{\"error\":\"token de alta rechazado\"}");
            return;
        }

        try (Connection conexion = DriverManager.getConnection("jdbc:sqlite:" + RUTA_BD); PreparedStatement buscar = conexion.prepareStatement("SELECT secreto, revocada FROM estaciones WHERE id = ?")) {
            buscar.setString(1, id);

            try (ResultSet resultado = buscar.executeQuery()) {
                if (resultado.next()) {
                    if (resultado.getInt("revocada") == 1) {
                        responder(exchange, 410, "{\"error\":\"credencial revocada\"}");
                        return;
                    }

                    // Si el Monitor se reinicia, vuelve a recibir el mismo secreto.
                    String secretoExistente = resultado.getString("secreto");
                    try (PreparedStatement actualizar = conexion.prepareStatement("UPDATE estaciones SET ubicacion = ? WHERE id = ?")) {
                        actualizar.setString(1, ubicacion);
                        actualizar.setString(2, id);
                        actualizar.executeUpdate();
                    }

                    responder(exchange, 200, respuestaAlta(id, ubicacion, secretoExistente));
                    return;
                }
            }

            byte[] secretoAleatorio = new byte[32];
            new SecureRandom().nextBytes(secretoAleatorio);
            String secretoB64 = Base64.getEncoder().encodeToString(secretoAleatorio);

            try (PreparedStatement insertar = conexion.prepareStatement("INSERT INTO estaciones(id, ubicacion, secreto) VALUES (?, ?, ?)")) {
                insertar.setString(1, id);
                insertar.setString(2, ubicacion);
                insertar.setString(3, secretoB64);
                insertar.executeUpdate();
            }

            responder(exchange, 201, respuestaAlta(id, ubicacion, secretoB64));
        } catch (SQLException e) {
            System.out.println("Error SQLite al registrar WS: " + e.getMessage());
            responder(exchange, 500, "{\"error\":\"no se pudo guardar el registro\"}");
        }
    }

    /** Endpoint privado: solo CENTRAL puede consultar secretos. */
    private static void secreto(HttpExchange exchange) throws IOException {
        if (!"GET".equals(exchange.getRequestMethod())) {
            responder(exchange, 405, "{\"error\":\"usa GET\"}");
            return;
        }

        String token = exchange.getRequestHeaders().getFirst("X-Token-Servicio");
        if (!tokenValido(token, TOKEN_SERVICIO)) {
            responder(exchange, 401, "{\"error\":\"token de servicio rechazado\"}");
            return;
        }

        String prefijo = "/internal/secrets/";
        String id = exchange.getRequestURI().getPath().substring(prefijo.length());
        id = URLDecoder.decode(id, StandardCharsets.UTF_8);

        try (Connection conexion = DriverManager.getConnection("jdbc:sqlite:" + RUTA_BD); PreparedStatement buscar = conexion.prepareStatement("SELECT secreto FROM estaciones WHERE id = ? AND revocada = 0")) {
            buscar.setString(1, id);

            try (ResultSet resultado = buscar.executeQuery()) {
                if (!resultado.next()) {
                    responder(exchange, 404, "{\"error\":\"estacion no registrada\"}");
                    return;
                }
                responder(exchange, 200, "{\"secreto\":\"" + resultado.getString("secreto") + "\"}");
            }
        } catch (SQLException e) {
            System.out.println("Error SQLite al consultar secreto: " + e.getMessage());
            responder(exchange, 500, "{\"error\":\"no se pudo consultar Registry\"}");
        }
    }

    /** Revoca para siempre la credencial de una estación. */
    private static void revocar(HttpExchange exchange) throws IOException {
        if (!"DELETE".equals(exchange.getRequestMethod())) {
            responder(exchange, 405, "{\"error\":\"usa DELETE\"}");
            return;
        }

        String prefijo = "/api/stations/";
        String id = exchange.getRequestURI().getPath().substring(prefijo.length());
        id = URLDecoder.decode(id, StandardCharsets.UTF_8);
        if (!id.matches("[A-Za-z0-9_-]{1,48}")) {
            responder(exchange, 400, "{\"error\":\"id no valido\"}");
            return;
        }

        String token = exchange.getRequestHeaders().getFirst("Authorization");
        if (!bearerTokenValido(token, TOKEN_ADMIN)) {
            responder(exchange, 401, "{\"error\":\"token administrador rechazado\"}");
            return;
        }

        try (Connection conexion = DriverManager.getConnection("jdbc:sqlite:" + RUTA_BD); PreparedStatement actualizar = conexion.prepareStatement("UPDATE estaciones SET revocada = 1, secreto = '' WHERE id = ?")) {
            actualizar.setString(1, id);
            int filas = actualizar.executeUpdate();
            if (filas == 0) {
                responder(exchange, 404, "{\"error\":\"estacion no encontrada\"}");
                return;
            }
            responder(exchange, 200, "{\"status\":\"revocada\"}");
        } catch (SQLException e) {
            System.out.println("Error SQLite al revocar WS: " + e.getMessage());
            responder(exchange, 500, "{\"error\":\"no se pudo revocar la credencial\"}");
        }
    }

    private static boolean tokenDeAltaValido(HttpExchange exchange, String id) {
        String tokenEnviado = exchange.getRequestHeaders().getFirst("Authorization");
        String esperado = tokenPara(id);
        return bearerTokenValido(tokenEnviado, esperado);
    }

    private static boolean bearerTokenValido(String recibido, String esperado) {
        String prefijo = "Bearer ";
        if (recibido == null || !recibido.startsWith(prefijo)) {
            return false;
        }
        return tokenValido(recibido.substring(prefijo.length()), esperado);
    }

    private static String tokenPara(String id) {
        for (String entrada : TOKENS_ALTA.split(";")) {
            String[] partes = entrada.split("=", 2);
            if (partes.length == 2 && partes[0].trim().equals(id)) {
                return partes[1].trim();
            }
        }
        return "";
    }

    private static boolean tokenValido(String recibido, String esperado) {
        if (recibido == null || esperado == null || esperado.isBlank()) {
            return false;
        }
        return MessageDigest.isEqual(
                recibido.getBytes(StandardCharsets.UTF_8),
                esperado.getBytes(StandardCharsets.UTF_8));
    }

    private static String leerCampo(String json, String nombre) {
        String etiqueta = "\"" + nombre + "\"";
        int inicioCampo = json.indexOf(etiqueta);
        if (inicioCampo == -1) {
            return null;
        }

        int dosPuntos = json.indexOf(':', inicioCampo + etiqueta.length());
        if (dosPuntos == -1) {
            return null;
        }

        int primeraComilla = json.indexOf('"', dosPuntos + 1);
        if (primeraComilla == -1) {
            return null;
        }

        StringBuilder valor = new StringBuilder();
        boolean caracterEscapado = false;
        for (int i = primeraComilla + 1; i < json.length(); i++) {
            char caracter = json.charAt(i);
            if (caracterEscapado) {
                valor.append(caracter);
                caracterEscapado = false;
            } else if (caracter == '\\') {
                caracterEscapado = true;
            } else if (caracter == '"') {
                return valor.toString();
            } else {
                valor.append(caracter);
            }
        }

        return null;
    }

    private static String respuestaAlta(String id, String ubicacion, String secreto) {
        return "{\"id\":\"" + escaparJson(id) + "\",\"ubicacion\":\"" + escaparJson(ubicacion) + "\",\"secreto\":\"" + secreto + "\"}";
    }

    private static String escaparJson(String texto) {
        return texto.replace("\\", "\\\\").replace("\"", "\\\"");
    }

    private static void responder(HttpExchange exchange, int codigo, String cuerpo) throws IOException {
        byte[] bytes = cuerpo.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", "application/json; charset=utf-8");
        exchange.getResponseHeaders().set("Cache-Control", "no-store");
        exchange.sendResponseHeaders(codigo, bytes.length);
        try (OutputStream salida = exchange.getResponseBody()) {
            salida.write(bytes);
        }
    }
}
