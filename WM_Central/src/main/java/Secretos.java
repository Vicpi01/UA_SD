import java.io.IOException;
import java.io.Reader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.SecureRandom;
import java.util.Base64;
import java.util.Properties;
import java.util.function.Function;

/*
Origen de los secretos de las estaciones. CENTRAL solo necesita saber "dado un id, ¿cuál es su secreto?".
Ahora mismo se lee de un fichero (secretos.properties); cuando el Registry esté listo, solo hay que
sustituir 'proveedor' por una función que lo consulte por HTTPS. El resto de CENTRAL no cambia.
Formato del fichero, una línea por estación:   WS-01=<secreto en Base64>
En Railway, donde no hay un fichero cómodo, se pueden dar en la variable de entorno SECRETOS:
    SECRETOS=WS-01=<secreto>;WS-02=<secreto>;WS-03=<secreto>
Si la estación está en la variable, se usa esa; si no, se busca en el fichero.
*/
public class Secretos {
    static final Path FICHERO = Path.of(System.getenv().getOrDefault("SECRETOS_PATH", "secretos.properties"));

    // Cambiar aquí cuando exista el Registry:  Secretos.proveedor = id -> consultarRegistry(id);
    static volatile Function<String, String> proveedor = Secretos::deEntornoOFichero;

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