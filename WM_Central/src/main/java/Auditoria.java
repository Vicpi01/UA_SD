import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.OffsetDateTime;
import java.time.temporal.ChronoUnit;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;

/*
Registro de auditoría de CENTRAL. Cada evento es una línea JSON con:
fecha y hora, nivel, quién lo origina y desde qué IP, qué acción y su detalle.
Se escribe en un fichero (variable AUDIT_PATH, por defecto auditoria.log; en Docker /data/auditoria.log)
y se guardan en memoria los últimos eventos para ofrecerlos por la API (/api/eventos).
*/
public class Auditoria {
    private static final Path FICHERO = Path.of(System.getenv().getOrDefault("AUDIT_PATH", "auditoria.log"));
    private static final int MAX_EN_MEMORIA = 200;
    private static final Deque<String> recientes = new ArrayDeque<>();

    // tipo: WS, FO, WM_W, PANEL o CENTRAL. id e ip pueden ser "-" si no se conocen.
    static synchronized void registrar(String nivel, String tipo, String id, String ip, String accion, String detalle) {
        String linea = "{\"ts\":\"" + OffsetDateTime.now().truncatedTo(ChronoUnit.MILLIS) + "\""
                + ",\"nivel\":\"" + esc(nivel) + "\""
                + ",\"origen\":{\"tipo\":\"" + esc(tipo) + "\",\"id\":\"" + esc(id) + "\",\"ip\":\"" + esc(ip) + "\"}"
                + ",\"accion\":\"" + esc(accion) + "\""
                + ",\"detalle\":\"" + esc(detalle) + "\"}";
        recientes.addFirst(linea);
        while (recientes.size() > MAX_EN_MEMORIA) recientes.removeLast();
        try {
            Files.writeString(FICHERO, linea + System.lineSeparator(), StandardCharsets.UTF_8,
                    StandardOpenOption.CREATE, StandardOpenOption.APPEND);
        } catch (IOException e) {
            System.out.println("No se pudo escribir la auditoría: " + e.getMessage());
        }
    }

    static void info(String tipo, String id, String ip, String accion, String detalle)  { registrar("INFO", tipo, id, ip, accion, detalle); }
    static void aviso(String tipo, String id, String ip, String accion, String detalle) { registrar("WARN", tipo, id, ip, accion, detalle); }
    static void error(String tipo, String id, String ip, String accion, String detalle) { registrar("ERROR", tipo, id, ip, accion, detalle); }

    // Los últimos eventos (el más reciente primero), ya en JSON, para la API.
    static synchronized List<String> ultimos(int limite) {
        List<String> r = new ArrayList<>();
        for (String l : recientes) {
            if (r.size() >= limite) break;
            r.add(l);
        }
        return r;
    }

    // Se usa dentro de un array JSON: {"eventos":[ ... ]}
    static String ultimosJson(int limite) {
        return "[" + String.join(",", ultimos(limite)) + "]";
    }

    private static String esc(String s) {
        if (s == null) return "-";
        StringBuilder sb = new StringBuilder();
        for (char c : s.toCharArray()) {
            switch (c) {
                case '\\' -> sb.append("\\\\");
                case '"' -> sb.append("\\\"");
                case '\n' -> sb.append("\\n");
                case '\r' -> sb.append("\\r");
                case '\t' -> sb.append("\\t");
                default -> { if (c < 0x20) sb.append(String.format("\\u%04x", (int) c)); else sb.append(c); }
            }
        }
        return sb.toString();
    }

    // Prueba rápida: AUDIT_PATH=prueba.log java Auditoria
    public static void main(String[] args) throws Exception {
        info("WS", "WS-01", "10.0.0.5", "AUTH_OK", "estacion autenticada");
        aviso("WS", "WS-02", "10.0.0.6", "AUTH_FAIL", "credenciales \"invalidas\"");
        error("CENTRAL", "-", "-", "ERROR", "linea 1\nlinea 2");
        List<String> u = ultimos(10);
        System.out.println("En memoria: " + u.size() + " (el primero es el más reciente)");
        u.forEach(System.out::println);
        List<String> f = Files.readAllLines(FICHERO);
        System.out.println("En fichero: " + f.size() + " líneas, una por evento");
        if (u.size() != 3 || f.size() < 3 || !u.get(0).contains("ERROR")) { System.out.println("FALLO"); System.exit(1); }
        System.out.println("OK");
    }

    static {
    try {
        if (Files.exists(FICHERO)) {
            List<String> lineas = Files.readAllLines(FICHERO, StandardCharsets.UTF_8);
            for (int i = Math.max(0, lineas.size() - MAX_EN_MEMORIA); i < lineas.size(); i++)
                if (!lineas.get(i).isBlank()) recientes.addFirst(lineas.get(i));
        }
    } catch (IOException e) {
        System.out.println("No se pudo leer la auditoría anterior: " + e.getMessage());
    }
}

}