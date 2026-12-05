import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;


public class Autenticacion {
    static final boolean ACTIVA = Boolean.parseBoolean(System.getenv().getOrDefault("AUTH_CRIPTO", "false"));
    static final int MAX_FALLOS = 3;

    // Clave de sesión vigente de cada estación (la usará el cifrado de mensajes).
    static final Map<String, byte[]> claves = new ConcurrentHashMap<>();

    // Estado de UNA conexión (cada Monitor tiene la suya).
    static class Sesion {
        String idPendiente;      // id que ha pedido autenticarse
        String desafio;          // desafío enviado y aún sin responder
        String id;               // id ya autenticado (null hasta entonces)
        byte[] clave;            // clave de sesión de esta conexión
        boolean autenticada;
        boolean cerrar;          // CENTRAL debe cortar la conexión tras responder
        int fallos;
    }

    // Devuelve la respuesta si el mensaje es de autenticación o debe rechazarse; null si CENTRAL lo procesa como siempre.
    static String manejar(Sesion s, String linea, String ip) {
        if (!ACTIVA) return null;
        String[] c = linea.split("#");
        if (c[0].equals("AUTH")) return auth(s, c, ip);
        if (c[0].equals("PROOF")) return proof(s, c, ip);

        if (!s.autenticada) {
            Auditoria.aviso("WS", c.length > 1 ? c[1] : "-", ip, "SIN_AUTENTICAR", "mensaje " + c[0] + " antes de autenticarse");
            return "KO#no autenticado";
        }
        // Una estación autenticada solo puede hablar en nombre de sí misma.
        if (c.length >= 2 && !c[1].equals(s.id)) {
            Auditoria.aviso("WS", s.id, ip, "SUPLANTACION", "intenta actuar como " + c[1] + " (" + c[0] + ")");
            return "KO#id no coincide con la sesion";
        }
        return null;
    }

    private static String auth(Sesion s, String[] c, String ip) {
        if (c.length != 2) return "KO#formato invalido";
        String id = c[1];
        if (s.autenticada && !id.equals(s.id)) return "KO#id no coincide con la sesion";
        String secreto = Secretos.de(id);
        if (secreto == null) {
            Auditoria.aviso("WS", id, ip, "AUTH_FALLIDA", "estacion sin credenciales");
            return "KO#credenciales desconocidas";
        }
        s.idPendiente = id;
        s.desafio = Cripto.aleatoriosB64(32);
        return "CHALLENGE#" + s.desafio;
    }

    private static String proof(Sesion s, String[] c, String ip) {
        if (c.length != 3) return "KO#formato invalido";
        if (s.desafio == null || !c[1].equals(s.idPendiente)) return "KO#secuencia invalida";
        String id = c[1];
        String desafio = s.desafio;
        s.desafio = null;                                   // cada desafío vale una sola vez
        String secreto = Secretos.de(id);

        if (secreto == null || !Cripto.iguales(Cripto.hmac(secreto, desafio), c[2])) {
            s.fallos++;
            Auditoria.aviso("WS", id, ip, "AUTH_FALLIDA", "prueba incorrecta (" + s.fallos + "/" + MAX_FALLOS + ")");
            if (s.fallos >= MAX_FALLOS) { s.cerrar = true; return "KO#demasiados intentos"; }
            return "KO#prueba incorrecta";
        }

        byte[] clave = Cripto.aleatorios(32);
        claves.put(id, clave);
        s.id = id; s.clave = clave; s.autenticada = true; s.fallos = 0;
        Auditoria.info("WS", id, ip, "AUTH_OK", "credenciales validadas; clave de sesion entregada");
        return "OK#" + Cripto.cifrar(Cripto.claveEnvoltorio(secreto, desafio), Cripto.aB64(clave), id);
    }
}