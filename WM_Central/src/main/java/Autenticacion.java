import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/*
Autenticación de las estaciones en CENTRAL (desafío-respuesta). El secreto nunca viaja por la red.
   Monitor -> AUTH#id
   CENTRAL -> CHALLENGE#desafío            (número aleatorio de un solo uso)
   Monitor -> PROOF#id#HMAC(secreto, desafío)
   CENTRAL -> OK#clave de sesión cifrada   (o KO#motivo)
Si la prueba es correcta, CENTRAL genera una clave AES para esa estación y se la entrega cifrada
con una clave que solo pueden calcular quienes conocen el secreto.
Después de la autenticación, los mensajes del socket y los de Kafka (ws-ordenes y ws-estado) van cifrados
con esa clave (AES-GCM). Se activa con la variable de entorno AUTH_CRIPTO=true (si no, CENTRAL funciona como en la Release 1).
*/
public class Autenticacion {
    static final boolean ACTIVA = Boolean.parseBoolean(System.getenv().getOrDefault("AUTH_CRIPTO", "false"));
    static final int MAX_FALLOS = 3;

    // Clave de sesión vigente de cada estación (la usará el cifrado de mensajes).
    static final Map<String, byte[]> claves = new ConcurrentHashMap<>();

    // Conexión autenticada de cada estación (para poder avisarle de una revocación) y estaciones con la clave revocada.
    static final Map<String, Sesion> sesiones = new ConcurrentHashMap<>();
    static final Set<String> revocadas = ConcurrentHashMap.newKeySet();

    // Estado de UNA conexión (cada Monitor tiene la suya).
    static class Sesion {
        String idPendiente;      // id que ha pedido autenticarse
        String desafio;          // desafío enviado y aún sin responder
        String secretoPendiente; // secreto de esa estación, consultado una sola vez al recibir AUTH
        String id;               // id ya autenticado (null hasta entonces)
        byte[] clave;            // clave de sesión de esta conexión
        boolean autenticada;
        boolean cifrado;         // a partir de aquí, todos los mensajes de esta conexión van cifrados
        boolean revocada;        // CENTRAL ha revocado su clave: se le avisa en su próxima respuesta y se corta
        boolean trasRevocacion;  // esta autenticación es la reautenticación posterior a una revocación
        boolean cerrar;          // CENTRAL debe cortar la conexión tras responder
        int fallos;
        int erroresCifrado;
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


    // Al cerrarse la conexión del Monitor, su clave deja de valer (solo si sigue siendo la de esta sesión).
    static void cerrar(Sesion s) {
        if (s.autenticada && s.clave != null) { claves.remove(s.id, s.clave); sesiones.remove(s.id, s); }
    }

    // ---- Revocación ----
    // Borra la clave de la estación y marca su conexión para cortarla. Hasta que se reautentique, CENTRAL
    // no le envía órdenes por Kafka ni acepta sus mensajes. Devuelve true si tenía una clave activa.
    static boolean revocar(String id, String ip) {
        boolean tenia = claves.remove(id) != null;
        revocadas.add(id);
        Sesion s = sesiones.get(id);
        if (s != null) s.revocada = true;
        Auditoria.aviso("CENTRAL", id, ip, "CLAVES_REVOCADAS",
                tenia ? "clave de sesion eliminada; la estacion debe autenticarse de nuevo" : "la estacion no tenia clave activa");
        return tenia;
    }

    // ---- Socket: cifrado de los mensajes tras la autenticación ----

    // Descifra lo recibido. Devuelve el texto en claro, o null si no se puede descifrar (se registra en la auditoría).
    static String entrada(Sesion s, String linea, String ip) {
        if (!ACTIVA || !s.cifrado) return linea;
        try {
            return Cripto.descifrar(s.clave, linea, s.id);
        } catch (SecurityException e) {
            s.erroresCifrado++;
            Auditoria.aviso("WS", s.id, ip, "ERROR_CIFRADO", "mensaje del socket no valido (" + s.erroresCifrado + "/" + MAX_FALLOS + ")");
            if (s.erroresCifrado >= MAX_FALLOS) s.cerrar = true;
            return null;
        }
    }

    // Cifra la respuesta. La respuesta a PROOF (la que lleva la clave) es la última que va en claro.
    static String salida(Sesion s, String respuesta) {
        if (!ACTIVA) return respuesta;
        if (s.revocada) { s.cerrar = true; return "REVOKED#" + s.id; }   // aviso en claro y se corta la conexión
        if (s.cifrado) return Cripto.cifrar(s.clave, respuesta, s.id);
        if (s.autenticada) s.cifrado = true;          // desde el siguiente mensaje, todo cifrado
        return respuesta;
    }

    // ---- Kafka: ws-ordenes (CENTRAL -> Engine) y ws-estado (Engine -> CENTRAL) ----
    // La clave del mensaje de Kafka es el id de la estación y va en claro; el valor va cifrado.
    // Una estación sin clave (todavía no autenticada) sigue funcionando sin cifrar, para poder migrar poco a poco.

    static String salidaKafka(String topic, String id, String valor) {
        if (!ACTIVA || !topic.equals("ws-ordenes")) return valor;
        if (id != null && revocadas.contains(id)) return null;      // clave revocada: no se envía nada a esa estación
        byte[] clave = id == null ? null : claves.get(id);
        return clave == null ? valor : Cripto.cifrar(clave, valor, id);
    }

    // Devuelve el texto en claro, o null si hay que descartar el mensaje.
    // (salidaKafka también devuelve null cuando no hay que enviar nada.)
    static String entradaKafka(String topic, String id, String valor) {
        if (!ACTIVA || !topic.equals("ws-estado")) return valor;
        if (id != null && revocadas.contains(id)) {
            Auditoria.aviso("WS", id, "-", "ERROR_CIFRADO", "mensaje de Kafka de una estacion con la clave revocada");
            return null;
        }
        byte[] clave = id == null ? null : claves.get(id);
        if (clave == null) return valor;                       // estación sin clave: se acepta sin cifrar
        if (valor.contains("#")) {                             // un mensaje cifrado en Base64 nunca contiene '#'
            Auditoria.aviso("WS", id, "-", "ERROR_CIFRADO", "mensaje de Kafka sin cifrar de una estacion con clave");
            return null;
        }
        try {
            return Cripto.descifrar(clave, valor, id);
        } catch (SecurityException e) {
            Auditoria.aviso("WS", id, "-", "ERROR_CIFRADO", "mensaje de Kafka no valido: " + e.getMessage());
            return null;
        }
    }

    private static String auth(Sesion s, String[] c, String ip) {
        if (c.length != 2) return "KO#formato invalido";
        String id = c[1];
        if (s.autenticada) return "KO#ya autenticado";     // para reautenticarse hay que abrir otra conexión
        String secreto;
        try {
            secreto = Secretos.de(id);
        } catch (Secretos.RegistryNoDisponible e) {
            Auditoria.error("CENTRAL", id, ip, "REGISTRY_NO_DISPONIBLE", e.getMessage());
            return "KO#registry no disponible";
        }
        if (secreto == null) {
            Auditoria.aviso("WS", id, ip, "AUTH_FALLIDA", "estacion sin credenciales");
            return "KO#credenciales desconocidas";
        }
        s.idPendiente = id;
        s.secretoPendiente = secreto;
        s.desafio = Cripto.aleatoriosB64(32);
        return "CHALLENGE#" + s.desafio;
    }

    private static String proof(Sesion s, String[] c, String ip) {
        if (c.length != 3) return "KO#formato invalido";
        if (s.desafio == null || !c[1].equals(s.idPendiente)) return "KO#secuencia invalida";
        String id = c[1];
        String desafio = s.desafio;
        s.desafio = null;                                   // cada desafío vale una sola vez
        String secreto = s.secretoPendiente;
        s.secretoPendiente = null;

        if (secreto == null || !Cripto.iguales(Cripto.hmac(secreto, desafio), c[2])) {
            s.fallos++;
            Auditoria.aviso("WS", id, ip, "AUTH_FALLIDA", "prueba incorrecta (" + s.fallos + "/" + MAX_FALLOS + ")");
            if (s.fallos >= MAX_FALLOS) { s.cerrar = true; return "KO#demasiados intentos"; }
            return "KO#prueba incorrecta";
        }

        byte[] clave = Cripto.aleatorios(32);
        claves.put(id, clave);
        s.id = id; s.clave = clave; s.autenticada = true; s.fallos = 0;
        s.trasRevocacion = revocadas.remove(id);
        sesiones.put(id, s);
        Auditoria.info("WS", id, ip, "AUTH_OK", "credenciales validadas; clave de sesion entregada");
        return "OK#" + Cripto.cifrar(Cripto.claveEnvoltorio(secreto, desafio), Cripto.aB64(clave), id);
    }
}