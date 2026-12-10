import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.time.Duration;
import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManagerFactory;
import java.io.InputStream;

/*
Esta clase registra un módulo de la WaterStation en WM_Registry y devuelve el secreto de su WS.
La petición siempre usa HTTPS para que el token y el secreto no viajen en claro.
*/
public class RegistroWS {
    static String registrar(String id, String ubicacion) {
        String urlRegistry = System.getenv().getOrDefault("REGISTRY_URL", "");
        String tokenAlta = System.getenv().getOrDefault("WS_ENROLL_TOKEN", "");

        if (!urlRegistry.startsWith("https://")) {
            System.out.println("REGISTRY_URL debe comenzar por https://");
            return null;
        }

        if (tokenAlta.isBlank()) {
            System.out.println("Falta configurar WS_ENROLL_TOKEN para " + id);
            return null;
        }

        try {
            if (urlRegistry.endsWith("/")) {
                urlRegistry = urlRegistry.substring(0, urlRegistry.length() - 1);
            }

            String cuerpo = "{\"id\":\"" + escaparJson(id) + "\",\"ubicacion\":\"" + escaparJson(ubicacion) + "\"}";
            URI direccion = URI.create(urlRegistry + "/api/stations/register");
            HttpRequest peticion = HttpRequest.newBuilder()
                    .uri(direccion)
                    .timeout(Duration.ofSeconds(10))
                    .header("Content-Type", "application/json; charset=utf-8")
                    .header("Authorization", "Bearer " + tokenAlta)
                    .POST(HttpRequest.BodyPublishers.ofString(cuerpo, StandardCharsets.UTF_8))
                    .build();

            HttpClient cliente = crearCliente();
            HttpResponse<String> respuesta = cliente.send(peticion, HttpResponse.BodyHandlers.ofString());
            if (respuesta.statusCode() != 200 && respuesta.statusCode() != 201) {
                System.out.println("Registry rechazó el alta de " + id + " (HTTP " + respuesta.statusCode() + ")");
                return null;
            }

            String secreto = leerCampoJSON(respuesta.body(), "secreto");
            if (secreto == null || secreto.isBlank()) {
                System.out.println("Registry no devolvió el secreto de " + id);
                return null;
            }
            System.out.println("Credencial recibida de Registry: " + id);
            return secreto;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            System.out.println("Se interrumpió el alta de " + id + " en Registry");
            return null;
        } catch (Exception e) {
            System.out.println("No se pudo registrar " + id + " en Registry: " + e.getMessage());
            return null;
        }
    }

    // En local se configura un truststore para confiar en el certificado autofirmado.
    // En Railway se deja vacío y Java comprueba el certificado público normalmente.
    static HttpClient crearCliente() throws Exception {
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

    // El secreto de Registry es Base64, así que para esta respuesta solo buscamos comillas.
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

    static String escaparJson(String texto) {
        return texto.replace("\\", "\\\\").replace("\"", "\\\"");
    }
}
