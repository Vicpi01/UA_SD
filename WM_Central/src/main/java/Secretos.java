import java.io.IOException;
import java.io.Reader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.SecureRandom;
import java.util.Base64;
import java.util.Properties;
import java.util.function.Function;


public class Secretos {
    static final Path FICHERO = Path.of(System.getenv().getOrDefault("SECRETOS_PATH", "secretos.properties"));

    // Cambiar aquí cuando exista el Registry:  Secretos.proveedor = id -> consultarRegistry(id);
    static volatile Function<String, String> proveedor = Secretos::deFichero;

    // Devuelve el secreto en Base64, o null si la estación no tiene credenciales.
    static String de(String id) { return proveedor.apply(id); }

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

    // Genera secretos nuevos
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