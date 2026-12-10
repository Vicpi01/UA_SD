import java.io.IOException;
import java.io.InputStream;
import java.io.Reader;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.security.SecureRandom;
import java.time.Duration;
import java.util.Base64;
import java.util.Properties;
import java.util.function.Function;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManagerFactory;

/*
Origen de los secretos de las estaciones. CENTRAL solo necesita saber "dado un id, ¿cuál es su secreto?".
Ahora mismo se lee de un fichero (secretos.properties); cuando el Registry esté listo, solo hay que
sustituir 'proveedor' por una función que lo consulte por HTTPS. El resto de CENTRAL no cambia.
Formato del fichero, una línea por estación:   WS-01=<secreto en Base64>
En Railway, donde no hay un fichero cómodo, se pueden dar en la variable de entorno SECRETOS:
    SECRETOS=WS-01=<secreto>;WS-02=<secreto>;WS-03=<secreto>
Si la estación está en la variable, se usa esa; si no, se busca en el fichero.

Si está definida la variable REGISTRY_URL, los secretos se piden al Registry por HTTPS (GET /internal/secrets/{id}
con la cabecera X-Token-Servicio) y NO se usa el modo anterior como alternativa si el Registry falla: así una
credencial revocada deja de valer en cuanto el Registry la borra. Variables:
    REGISTRY_URL                    https://dominio-del-registry   (sin /internal/secrets)
    REGISTRY_SERVICE_TOKEN          el mismo token de servicio que tiene el Registry
    REGISTRY_TRUSTSTORE_PATH        (opcional) truststore PKCS12 si el certificado es autofirmado
    REGISTRY_TRUSTSTORE_PASSWORD    (opcional) su contraseña
*/
public class Secretos {
    static final Path FICHERO = Path.of(System.getenv().getOrDefault("SECRETOS_PATH", "secretos.properties"));

    static final String REGISTRY_URL = System.getenv("REGISTRY_URL");
    static final boolean USA_REGISTRY = REGISTRY_URL != null && !REGISTRY_URL.isBlank();

    // Registry si está configurado; si no, la variable SECRETOS o el fichero.
    static volatile Function<String, String> proveedor = USA_REGISTRY ? Secretos::deRegistry : Secretos::deEntornoOFichero;

    // El Registry no ha podido contestar (caído, certificado no confiable, token de servicio incorrecto...).
    // Es distinto de "la estación no existe", que devuelve null.
    static class RegistryNoDisponible extends RuntimeException {
        RegistryNoDisponible(String motivo) { super(motivo); }
    }

    private static HttpClient cliente;

    private static synchronized HttpClient cliente() throws Exception {
        if (cliente == null) {
            HttpClient.Builder b = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(3));
            String ruta = System.getenv("REGISTRY_TRUSTSTORE_PATH");
            if (ruta != null && !ruta.isBlank()) {            // certificado autofirmado: confiar solo en ese
                char[] clave = System.getenv().getOrDefault("REGISTRY_TRUSTSTORE_PASSWORD", "").toCharArray();
                KeyStore ks = KeyStore.getInstance("PKCS12");
                try (InputStream in = Files.newInputStream(Path.of(ruta))) { ks.load(in, clave); }
                TrustManagerFactory tmf = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
                tmf.init(ks);
                SSLContext ctx = SSLContext.getInstance("TLS");
                ctx.init(null, tmf.getTrustManagers(), null);
                b.sslContext(ctx);
            }
            cliente = b.build();
        }
        return cliente;
    }

    // Pide el secreto de una estación al Registry. null = no existe (o revocada). Lanza RegistryNoDisponible si falla.
    static String deRegistry(String id) {
        if (!id.matches("[A-Za-z0-9_-]{1,48}")) return null;           // el mismo formato de id que acepta el Registry
        try {
            String base = REGISTRY_URL.endsWith("/") ? REGISTRY_URL.substring(0, REGISTRY_URL.length() - 1) : REGISTRY_URL;
            HttpRequest peticion = HttpRequest.newBuilder(URI.create(base + "/internal/secrets/" + id))
                    .timeout(Duration.ofSeconds(3))
                    .header("X-Token-Servicio", System.getenv().getOrDefault("REGISTRY_SERVICE_TOKEN", ""))
                    .GET().build();
            HttpResponse<String> r = cliente().send(peticion, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
            if (r.statusCode() == 404) return null;
            if (r.statusCode() != 200) throw new RegistryNoDisponible("el Registry respondio " + r.statusCode());
            Matcher m = Pattern.compile("\"secreto\"\\s*:\\s*\"([^\"]*)\"").matcher(r.body());
            if (!m.find() || m.group(1).isBlank()) return null;
            return m.group(1);
        } catch (RegistryNoDisponible e) {
            throw e;
        } catch (Exception e) {
            throw new RegistryNoDisponible(e.getClass().getSimpleName() + ": " + e.getMessage());
        }
    }

    // Devuelve el secreto en Base64, o null si la estación no tiene credenciales.
    static String de(String id) { return proveedor.apply(id); }

    static String deEntornoOFichero(String id) {
        String s = deEntorno(id);
        return s != null ? s : deFichero(id);
    }

    // Variable de entorno SECRETOS: pares id=secreto separados por ; , o espacios. El '=' final del Base64 no estorba
    // porque cada par se corta solo en el primer '='.
    static String deEntorno(String id) {
        String todo = System.getenv("SECRETOS");
        if (todo == null || todo.isBlank()) return null;
        for (String par : todo.trim().split("[;,\\s]+")) {
            int i = par.indexOf('=');
            if (i > 0 && par.substring(0, i).trim().equals(id)) return par.substring(i + 1).trim();
        }
        return null;
    }

    // Se lee en cada consulta, así se pueden añadir estaciones sin reiniciar CENTRAL.
    static String deFichero(String id) {
        if (!Files.exists(FICHERO)) return null;
        try (Reader r = Files.newBufferedReader(FICHERO, StandardCharsets.UTF_8)) {
            Properties p = new Properties();
            p.load(r);
            String s = p.getProperty(id);
            return s == null || s.isBlank() ? null : s.trim();
        } catch (IOException e) {
            System.out.println("No se pudo leer " + FICHERO + ": " + e.getMessage());
            return null;
        }
    }

    // Genera secretos nuevos:   java Secretos.java WS-01 WS-02 WS-03
    // Imprime las líneas listas para pegar en secretos.properties.
    public static void main(String[] ids) {
        SecureRandom rnd = new SecureRandom();
        for (String id : ids) {
            byte[] b = new byte[32];
            rnd.nextBytes(b);
            System.out.println(id + "=" + Base64.getEncoder().encodeToString(b));
        }
    }
}