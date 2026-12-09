import java.io.IOException;
import java.io.Reader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.io.InputStream;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.security.KeyStore;
import java.security.SecureRandom;
import java.time.Duration;
import java.util.Base64;
import java.util.Properties;
import java.util.function.Function;
import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManagerFactory;

/*
Origen de los secretos de las estaciones. Si REGISTRY_URL está configurada,
CENTRAL consulta el secreto por HTTPS. Si no está configurada, se mantiene
el modo de Release 1 con el fichero o la variable SECRETOS.
*/
public class Secretos {
    static final Path FICHERO = Path.of(System.getenv().getOrDefault("SECRETOS_PATH", "secretos.properties"));
    static final String URL_REGISTRY = System.getenv().getOrDefault("REGISTRY_URL", "");
    static final String TOKEN_SERVICIO = System.getenv().getOrDefault("REGISTRY_SERVICE_TOKEN", "");

    // Permite cambiar la fuente del secreto sin cambiar el código de Autenticacion.
    static volatile Function<String, String> proveedor = Secretos::consultarSegunConfiguracion;

    // Devuelve el secreto en Base64, o null si la estación no tiene credenciales.
    static String de(String id) {
        return proveedor.apply(id);
    }

    // Cuando hay una URL, Registry es la fuente de credenciales. Si no, se conserva Release 1.
    static String consultarSegunConfiguracion(String id) {
        if (URL_REGISTRY.isBlank()) {
            return deEntornoOFichero(id);
        }
        return consultarRegistry(id);
    }

    // Pide a Registry el secreto de una estación por una conexión HTTPS.
    static String consultarRegistry(String id) {
        if (!URL_REGISTRY.startsWith("https://")) {
            System.out.println("REGISTRY_URL debe comenzar por https://");
            return null;
        }

        if (TOKEN_SERVICIO.isBlank()) {
            System.out.println("Falta configurar REGISTRY_SERVICE_TOKEN");
            return null;
        }

        try {
            String url = URL_REGISTRY;
            if (url.endsWith("/")) {
                url = url.substring(0, url.length() - 1);
            }
            String idCodificado = URLEncoder.encode(id, StandardCharsets.UTF_8);
            URI direccion = URI.create(url + "/internal/secrets/" + idCodificado);

            HttpRequest peticion = HttpRequest.newBuilder()
                    .uri(direccion)
                    .timeout(Duration.ofSeconds(5))
                    .header("X-Token-Servicio", TOKEN_SERVICIO)
                    .GET()
                    .build();

            HttpClient cliente = crearClienteRegistry();
            HttpResponse<String> respuesta = cliente.send(peticion, HttpResponse.BodyHandlers.ofString());

            if (respuesta.statusCode() != 200) {
                System.out.println("Registry respondió HTTP " + respuesta.statusCode() + " al consultar " + id);
                return null;
            }

            String secreto = leerCampoJSON(respuesta.body(), "secreto");
            if (secreto == null || secreto.isBlank()) {
                System.out.println("Registry no devolvió el secreto de " + id);
                return null;
            }
            return secreto;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            System.out.println("Se interrumpió la consulta de Registry para " + id);
            return null;
        } catch (Exception e) {
            System.out.println("No se pudo consultar Registry para " + id + ": " + e.getMessage());
            return null;
        }
    }

    // Si hay un truststore local, se usa para confiar en el certificado de Registry.
    // En Railway, si el certificado es público, se utiliza la lista de certificados de Java.
    static HttpClient crearClienteRegistry() throws Exception {
        HttpClient.Builder constructor = HttpClient.newBuilder();
        constructor.connectTimeout(Duration.ofSeconds(5));

        String rutaTruststore = System.getenv().getOrDefault("REGISTRY_TRUSTSTORE_PATH", "");
        if (!rutaTruststore.isBlank()) {
            String password = System.getenv().getOrDefault("REGISTRY_TRUSTSTORE_PASSWORD", "");
            if (password.isBlank()) {
                throw new IllegalStateException("Falta configurar REGISTRY_TRUSTSTORE_PASSWORD");
            }

            KeyStore truststore = KeyStore.getInstance("PKCS12");
            try (InputStream entrada = Files.newInputStream(Path.of(rutaTruststore))) {
                truststore.load(entrada, password.toCharArray());
            }

            TrustManagerFactory gestores = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
            gestores.init(truststore);
            SSLContext contexto = SSLContext.getInstance("TLS");
            contexto.init(null, gestores.getTrustManagers(), null);
            constructor.sslContext(contexto);
        }

        return constructor.build();
    }

    // Busca el valor de un campo sencillo dentro del JSON que devuelve Registry.
    static String leerCampoJSON(String json, String nombre) {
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

        int ultimaComilla = json.indexOf('"', primeraComilla + 1);
        if (ultimaComilla == -1) {
            return null;
        }

        return json.substring(primeraComilla + 1, ultimaComilla);
    }

    // Mantiene la compatibilidad con Release 1 mientras no se configure Registry.
    static String deEntornoOFichero(String id) {
        String secreto = deEntorno(id);
        if (secreto != null) {
            return secreto;
        }
        return deFichero(id);
    }

    // Variable SECRETOS: pares id=secreto separados por punto y coma, coma o espacios.
    static String deEntorno(String id) {
        String todo = System.getenv("SECRETOS");
        if (todo == null || todo.isBlank()) {
            return null;
        }

        for (String par : todo.trim().split("[;,\\s]+")) {
            int separador = par.indexOf('=');
            if (separador > 0) {
                String idDelPar = par.substring(0, separador).trim();
                if (idDelPar.equals(id)) {
                    return par.substring(separador + 1).trim();
                }
            }
        }
        return null;
    }

    // Se lee en cada consulta, así se pueden añadir estaciones sin reiniciar CENTRAL.
    static String deFichero(String id) {
        if (!Files.exists(FICHERO)) {
            return null;
        }

        try (Reader entrada = Files.newBufferedReader(FICHERO, StandardCharsets.UTF_8)) {
            Properties propiedades = new Properties();
            propiedades.load(entrada);
            String secreto = propiedades.getProperty(id);
            if (secreto == null || secreto.isBlank()) {
                return null;
            }
            return secreto.trim();
        } catch (IOException e) {
            System.out.println("No se pudo leer " + FICHERO + ": " + e.getMessage());
            return null;
        }
    }

    // Genera secretos nuevos: java Secretos.java WS-01 WS-02
    public static void main(String[] ids) {
        SecureRandom aleatorio = new SecureRandom();
        for (String id : ids) {
            byte[] secreto = new byte[32];
            aleatorio.nextBytes(secreto);
            System.out.println(id + "=" + Base64.getEncoder().encodeToString(secreto));
        }
    }
}
