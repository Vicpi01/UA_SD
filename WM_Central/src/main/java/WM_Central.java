import java.io.BufferedInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.ConcurrentHashMap;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Locale;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;




public class WM_Central {
    public static void main(String[] args) throws Exception {
        int puerto = Integer.parseInt(args.length > 0 ? args[0]
                : System.getenv().getOrDefault("CENTRAL_PORT", "7000"));
        String broker = args.length > 1 ? args[1]
                : System.getenv().getOrDefault("KAFKA_BROKER", "localhost:9092");
        System.out.println("Broker Kafka configurado: " + broker);

        initBD();
        cargarEstaciones();
        mostrarPanel();
        iniciarWeb();
        crearTopics(broker);
        iniciarKafka(broker);

        try (ServerSocket servidor = new ServerSocket(puerto)) {
            System.out.println("CENTRAL escuchando en el puerto " + puerto);
            while (true) {
                Socket cliente = servidor.accept();
                new Thread(() -> atender(cliente)).start();
            }
        }
    }

    // Atiende a UN cliente (se ejecuta en su propio hilo)
    static void atender(Socket cliente) {
        String idEstacion = null;
        String ip = cliente.getInetAddress().getHostAddress();
        Autenticacion.Sesion sesion = new Autenticacion.Sesion();
        try (cliente;
             InputStream in = new BufferedInputStream(cliente.getInputStream());
             OutputStream out = cliente.getOutputStream()) {
            
            cliente.setSoTimeout(5000);   // si pasan 5 s sin recibir nada, se corta
            
            
            String linea;
        
            while ((linea = Trama.recibir(in, out)) != null) {
                linea = Autenticacion.entrada(sesion, linea, ip);
                String respuesta;
                if (linea == null) {
                    respuesta = "KO#mensaje cifrado invalido";
                } else {
                    if (!linea.startsWith("PING#")) System.out.println("Recibido: " + linea);
                    respuesta = Autenticacion.manejar(sesion, linea, ip);
                    if (respuesta == null) respuesta = procesar(linea, ip);
                }
            
                if (sesion.autenticada && idEstacion == null) {
                    idEstacion = sesion.id;
                    Estacion e = estaciones.get(idEstacion);
                    if (e != null) {
                        e.estado = sesion.trasRevocacion ? "FUERA_DE_SERVICIO" : "DISPONIBLE";
                        mostrarPanel();
                    }
                }
                if (respuesta.equals("OK") && (linea != null)
                        && (linea.startsWith("REGISTER#") || linea.startsWith("AUTH#"))) {
                    idEstacion = linea.split("#")[1];
                }
                Trama.enviar(in, out, Autenticacion.salida(sesion, respuesta));
                if (sesion.cerrar) break;
            }
        } catch (SocketTimeoutException e) {
            System.out.println("Sin latidos de " + idEstacion + ": se marca como desconectada");
        } catch (IOException e) {
            System.out.println("Conexión cerrada: " + e.getMessage());
        }finally {
            Autenticacion.cerrar(sesion);
            if (idEstacion != null) {
                Estacion est = estaciones.get(idEstacion);
                if (est != null) {
                    if (est.estado.equals("REGANDO")) {
                        String fo = est.operario;
                        evento("Monitor caído durante un riego en " + idEstacion + ": se corta el riego");
                        enviarKafka("ws-ordenes", idEstacion, idEstacion + "#STOP");
                        enviarKafka("fo-respuestas", fo, fo + "#CAIDA#" + idEstacion);
                    }
                    est.estado = "DESCONECTADA";
                    Auditoria.aviso("WS", idEstacion, ip, "ESTACION_CAIDA", "sin latidos o conexion cerrada");
                    est.caudal = 0; est.volumen = 0; est.operario = "-";
                }
                mostrarPanel();
            }
        }
    }

    static final String DB_URL = "jdbc:sqlite:"
        + System.getenv().getOrDefault("DB_PATH", "central.db");
    
    // Crea el fichero central.db y la tabla si no existen
    static void initBD() throws SQLException {
        try (Connection c = DriverManager.getConnection(DB_URL);
             Statement st = c.createStatement()) {
            st.execute("CREATE TABLE IF NOT EXISTS estaciones ("
                     + "id TEXT PRIMARY KEY, "
                     + "ubicacion TEXT NOT NULL)");

            st.execute("CREATE TABLE IF NOT EXISTS operarios (id TEXT PRIMARY KEY)");
            st.execute("DELETE FROM operarios");
            st.execute("CREATE TABLE IF NOT EXISTS riegos (id INTEGER PRIMARY KEY AUTOINCREMENT, estacion TEXT, operario TEXT, "
                + "inicio TEXT, fin TEXT, duracion_prevista INTEGER, duracion INTEGER, volumen REAL, estado TEXT)");
                st.execute("UPDATE riegos SET estado = 'INTERRUMPIDO', fin = datetime('now') WHERE estado = 'EN_CURSO'");

            try (PreparedStatement ps = c.prepareStatement("INSERT OR IGNORE INTO operarios (id) VALUES (?)")) {
                for (String op : System.getenv().getOrDefault("OPERARIOS",
                        "FO-01,FO-02,FO-03,FO-04,FO-05,FO-06,FO-07,FO-08,FO-09,FO-10").split(",")) {
                    ps.setString(1, op.trim());
                    ps.executeUpdate();
                }
            }
            
            
        
            st.execute("CREATE TABLE IF NOT EXISTS operarios (id TEXT PRIMARY KEY)");
            try (PreparedStatement ps = c.prepareStatement("INSERT OR IGNORE INTO operarios (id) VALUES (?)")) {
                for (String op : System.getenv().getOrDefault("OPERARIOS", "FO-01,FO-02,FO-03").split(",")) {
                    ps.setString(1, op.trim());
                    ps.executeUpdate();
                }
            }
        }
    }


    // Guarda la estación; si el id ya existía, actualiza la ubicación
    static boolean registrar(String id, String ubicacion) {
        String sql = "INSERT OR REPLACE INTO estaciones (id, ubicacion) VALUES (?, ?)";
        try (Connection c = DriverManager.getConnection(DB_URL);
             PreparedStatement ps = c.prepareStatement(sql)) {
            ps.setString(1, id);
            ps.setString(2, ubicacion);
            ps.executeUpdate();
            Estacion e = new Estacion(id, ubicacion);
            e.estado = "DISPONIBLE";
            estaciones.put(id, e);
            mostrarPanel();
            return true;
        } catch (SQLException e) {
            System.out.println("Error BD: " + e.getMessage());
            return false;
        }
    }



    // Aquí vivirá la lógica del protocolo
    static String procesar(String mensaje,String ip) {
        String[] campos = mensaje.split("#");
        if (campos[0].equals("REGISTER") && campos.length == 3) {
            return registrar(campos[1], campos[2]) ? "OK" : "KO#error de base de datos";
        }
        if (campos[0].equals("AUTH") && campos.length == 2) {
            Estacion e = estaciones.get(campos[1]);
            if (e == null) {
                Auditoria.aviso("WS", campos[1], ip, "AUTH_FAIL", "estacion no registrada");
                return "KO#estacion no registrada";
            }
            e.estado = "DISPONIBLE";
            Auditoria.info("WS", campos[1], ip, "AUTH_OK", "estacion autenticada");
            mostrarPanel();
            return "OK";
        }

        if (campos[0].equals("PING") && campos.length == 2) return "OK";
        if (campos[0].equals("FAULT") && campos.length == 2) return fuga(campos[1], ip);
        if (campos[0].equals("RECOVER") && campos.length == 2) {
            Auditoria.info("WS", campos[1], ip, "RECUPERADA", "fuga resuelta");
            return cambiarEstado(campos[1], "DISPONIBLE");
        }


        return "KO#formato invalido";
    }



    static class Estacion {
        final String id, ubicacion;
        volatile String estado = "DESCONECTADA";
        volatile double caudal = 0, volumen = 0;
        volatile String operario = "-";
        volatile boolean alerta = false, bloqueoPorClima = false, lluvia = false;
        volatile String alertaMotivo = "-", ciudad = "-";
        volatile double temp = Double.NaN;
        Estacion(String id, String ubicacion) { this.id = id; this.ubicacion = ubicacion; }
    }

    static final Map<String, Estacion> estaciones = new ConcurrentHashMap<>();

    // Lee la BD y deja todas las estaciones como DESCONECTADA
    static void cargarEstaciones() throws SQLException {
        try (Connection c = DriverManager.getConnection(DB_URL);
             Statement st = c.createStatement();
             ResultSet rs = st.executeQuery("SELECT id, ubicacion FROM estaciones")) {
            while (rs.next()) {
                estaciones.put(rs.getString("id"),
                               new Estacion(rs.getString("id"), rs.getString("ubicacion")));
            }
        }
    }

    static void mostrarPanel() {
        System.out.println("=== ESTACIONES ===");
        for (Estacion e : estaciones.values()) {
            String extra = e.estado.equals("REGANDO")
                    ? String.format("%.1f L/min  %.1f L  %s", e.caudal, e.volumen, e.operario) : "";
            System.out.printf("%-8s %-20s %-12s %s%n", e.id, e.ubicacion, e.estado, extra);
        }
        System.out.println("==================");
    }


    static String cambiarEstado(String id, String estado) {
       Estacion e = estaciones.get(id);
       if (e == null) return "KO#estacion no registrada";
       e.estado = estado;
       mostrarPanel();
       return "OK";
    }

    static KafkaProducer<String, String> productor;
    static void enviarKafka(String topic, String clave, String valor) {
        try {
            String v = Autenticacion.salidaKafka(topic, clave, valor);
            if (v != null && productor != null) productor.send(new ProducerRecord<>(topic, clave, v));
        } catch (Exception e) {
            System.out.println("Kafka no disponible: " + e.getMessage());
        }
    }

    static Properties propsConsumidor(String broker, String grupo) {
        Properties p = new Properties();
        p.put("bootstrap.servers", broker);
        p.put("group.id", grupo);
        p.put("key.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
        p.put("value.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
        p.put("auto.offset.reset", "earliest");
        return p;
    }

    static void iniciarKafka(String broker) {
        Properties pp = new Properties();
        pp.put("bootstrap.servers", broker);
        pp.put("key.serializer", "org.apache.kafka.common.serialization.StringSerializer");
        pp.put("value.serializer", "org.apache.kafka.common.serialization.StringSerializer");
        pp.put("max.block.ms", "3000");
        productor = new KafkaProducer<>(pp);

        new Thread(() -> escuchar(broker, "central", "fo-peticiones", WM_Central::atenderPeticion)).start();
        new Thread(() -> escuchar(broker, "central-estado", "ws-estado", WM_Central::procesarEstado)).start();
        ScheduledExecutorService reloj = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread t = new Thread(r); t.setDaemon(true); return t; });
        reloj.scheduleAtFixedRate(() -> enviarKafka("ws-lista", "estado", listaTexto()), 2, 5, TimeUnit.SECONDS);
    }

    static void escuchar(String broker, String grupo, String topic, java.util.function.Consumer<String> accion) {
        try (KafkaConsumer<String, String> c = new KafkaConsumer<>(propsConsumidor(broker, grupo))) {
            c.subscribe(List.of(topic));
            System.out.println("Kafka: escuchando " + topic);
            while (true) {
                for (ConsumerRecord<String, String> r : c.poll(Duration.ofMillis(500))) {
                    try {
                        String v = Autenticacion.entradaKafka(topic, r.key(), r.value());
                        if (v != null) accion.accept(v);
                    }
                    catch (Exception ex) { System.out.println("Mensaje inválido en " + topic + ": " + r.value()); }
                }
            }
        } catch (Exception ex) {
            System.out.println("Error Kafka (" + topic + "): " + ex.getMessage());
        }
    }


    static final int DURACION_RIEGO = Integer.parseInt(System.getenv().getOrDefault("DURACION_RIEGO", "30"));

    static void atenderPeticion(String valor) {
        evento("Petición de riego: " + valor);
        String[] c = valor.split("#");                        // idFO#idWS   o   idFO#idWS#segundos
        if (c.length < 2 || c.length > 3) return;
        String idFO = c[0];

        if (!idFO.equals("CENTRAL") && !operarioExiste(idFO)) {
            evento("Operario desconocido: " + idFO);
            Auditoria.aviso("FO", idFO, "-", "RIEGO_DENEGADO", "operario desconocido");
            enviarKafka("fo-respuestas", idFO, idFO + "#KO#operario desconocido");
            return;
        }

        int duracion = DURACION_RIEGO;
        if (c.length == 3) {
            try { duracion = Integer.parseInt(c[2].trim()); } catch (NumberFormatException ex) { /* se queda la duración por defecto */ }
        }

        Estacion e = estaciones.get(c[1]);
        String respuesta;
        if (e == null) {
            respuesta = idFO + "#KO#estacion inexistente";
        } else synchronized (e) {
            if (!e.estado.equals("DISPONIBLE")) {
                respuesta = idFO + "#KO#estacion no disponible (" + e.estado + ")";
            } else {
                e.estado = "REGANDO"; e.operario = idFO; e.caudal = 0; e.volumen = 0;
                respuesta = idFO + "#OK#" + e.id;
                enviarKafka("ws-ordenes", e.id, e.id + "#START#" + idFO + "#" + duracion);
                registrarInicioRiego(e.id, idFO, duracion);
            }
        }

        if (respuesta.contains("#KO#")) Auditoria.aviso("FO", idFO, "-", "RIEGO_DENEGADO", respuesta.split("#", 3)[2] + " (" + c[1] + ")"); 
        else Auditoria.info("FO", idFO, "-", "RIEGO_INICIO", c[1] + " durante " + duracion + " s");
        evento("Respuesta al FO: " + respuesta);
        enviarKafka("fo-respuestas", idFO, respuesta);
        mostrarPanel();
    }

    static void procesarEstado(String valor) {
        System.out.println("Estado recibido: " + valor);
        String[] c = valor.split("#");
        if (c.length < 2) return;
        Estacion e = estaciones.get(c[0]);
        if (e == null) { System.out.println("Ignorado: estación desconocida " + c[0]); return; }
    
        if (c[1].equals("RIEGO") && c.length == 5) {            // idWS#RIEGO#caudal#volumen#idFO
            if (!e.estado.equals("REGANDO")) {
                System.out.println("Ignorado: " + e.id + " no está regando (" + e.estado + ")");
                // Riego huérfano (p. ej. CENTRAL se reinició): se ordena parar a la estación.
                enviarKafka("ws-ordenes", e.id, e.id + "#STOP");
                return;
            }
            e.caudal = Double.parseDouble(c[2]);
            e.volumen = Double.parseDouble(c[3]);
            e.operario = c[4];
            enviarKafka("fo-respuestas", c[4], c[4] + "#RIEGO#" + e.id + "#" + c[2] + "#" + c[3]);
        } else if (c[1].equals("FIN") && c.length == 5) {       // idWS#FIN#volumen#duracion#idFO
            if (e.estado.equals("REGANDO")) e.estado = "DISPONIBLE";
            e.caudal = 0; e.volumen = 0; e.operario = "-";
            registrarFinRiego(e.id, Double.parseDouble(c[2]), Integer.parseInt(c[3]));
            evento("Riego finalizado en " + e.id + ": " + c[2] + " L en " + c[3] + " s (" + c[4] + ")");
            Auditoria.info("WS", e.id, "-", "RIEGO_FIN", c[2] + " L en " + c[3] + " s (" + c[4] + ")");
            if (e.alerta && e.estado.equals("DISPONIBLE")) bloquearPorClima(e);
            enviarKafka("fo-respuestas", c[4], c[4] + "#FIN#" + e.id + "#" + c[2] + "#" + c[3]);
        } else {
            System.out.println("Ignorado: mensaje no reconocido");
            return;
        }
        mostrarPanel();
    }


    static String fuga(String id, String ip) {
        Estacion e = estaciones.get(id);
        if (e == null) return "KO#estacion no registrada";
        Auditoria.aviso("WS", id, ip, "FUGA", e.estado.equals("REGANDO") ? "fuga durante un riego de " + e.operario : "fuga detectada");
        if (e.estado.equals("REGANDO")) {
            enviarKafka("ws-ordenes", id, id + "#STOP");
            enviarKafka("fo-respuestas", e.operario, e.operario + "#FUGA#" + id);
            evento("Riego cortado por fuga en " + id);
        }
        e.estado = "FUGA";
        e.caudal = 0; e.volumen = 0;
        mostrarPanel();
        return "OK";
    }


    static void crearTopics(String broker) {
        Properties p = new Properties();
        p.put("bootstrap.servers", broker);
        try (AdminClient admin = AdminClient.create(p)) {
            admin.createTopics(List.of(
                    new NewTopic("fo-peticiones", 1, (short) 1),
                    new NewTopic("fo-respuestas", 1, (short) 1),
                    new NewTopic("ws-ordenes", 1, (short) 1),
                    new NewTopic("ws-estado", 1, (short) 1),
                    new NewTopic("ws-lista", 1, (short) 1))).all().get();
        } catch (Exception e) {
            System.out.println("Topics: " + e.getMessage());   // si ya existen, no pasa nada
        }
    }


    static boolean operarioExiste(String id) {
        try (Connection c = DriverManager.getConnection(DB_URL);
             PreparedStatement ps = c.prepareStatement("SELECT 1 FROM operarios WHERE id = ?")) {
            ps.setString(1, id);
            try (ResultSet rs = ps.executeQuery()) { return rs.next(); }
        } catch (SQLException e) {
            System.out.println("Error BD: " + e.getMessage());
            return false;
        }
    }




    static final ConcurrentLinkedDeque<String> eventos = new ConcurrentLinkedDeque<>();

    static void evento(String texto) {
        String linea = java.time.LocalTime.now().withNano(0) + "  " + texto;
        System.out.println(linea);
        eventos.addFirst(linea);
        while (eventos.size() > 30) eventos.removeLast();
    }


    static boolean aplicable(String accion, Estacion e) {
        return switch (accion) {
            case "START" -> e.estado.equals("DISPONIBLE");
            case "STOP" -> e.estado.equals("REGANDO");
            case "BLOCK" -> !e.estado.equals("DESCONECTADA") && !e.estado.equals("FUERA_DE_SERVICIO");
            case "ACTIVATE" -> e.estado.equals("FUERA_DE_SERVICIO");
            default -> false;
        };
    }

    
    static String ordenar(String accion, String ws, String segundos) {
        List<Estacion> objetivo = new ArrayList<>();
        if (ws.equals("ALL")) {
            objetivo.addAll(estaciones.values());
        } else {
            Estacion e = estaciones.get(ws);
            if (e == null) return "KO#estacion inexistente";
            objetivo.add(e);
        }
        for (Estacion e : objetivo) {
            if (ws.equals("ALL") && !aplicable(accion, e)) continue;
            switch (accion) {
                case "START" -> atenderPeticion("CENTRAL#" + e.id + (segundos.matches("\\d+") ? "#" + segundos : ""));
                case "STOP" -> parar(e);
                case "BLOCK" -> bloquear(e);
                case "ACTIVATE" -> activar(e);
                default -> { return "KO#accion desconocida"; }
            }
        }
        return "OK";
    }

    static void bloquear(Estacion e) {
        if (e.estado.equals("DESCONECTADA")) { evento("No se puede bloquear " + e.id + ": está desconectada"); return; }
        if (e.estado.equals("REGANDO")) {
            String fo = e.operario;
            enviarKafka("ws-ordenes", e.id, e.id + "#STOP");
            enviarKafka("fo-respuestas", fo, fo + "#BLOQUEADA#" + e.id);
        }
        e.estado = "FUERA_DE_SERVICIO";
        e.caudal = 0; e.volumen = 0; e.operario = "-";
        enviarKafka("ws-ordenes", e.id, e.id + "#BLOCK");
        evento(e.id + " puesta Fuera de servicio por CENTRAL");
        Auditoria.aviso("PANEL", "-", "-", "BLOQUEO", e.id + " puesta fuera de servicio");
        mostrarPanel();
    }

    static void activar(Estacion e) {
        if (e.estado.equals("FUERA_DE_SERVICIO")) {
            e.estado = "DISPONIBLE";
            enviarKafka("ws-ordenes", e.id, e.id + "#ACTIVATE");
            evento(e.id + " activada por CENTRAL");
            Auditoria.info("PANEL", "-", "-", "ACTIVACION", e.id + " activada"); 
            mostrarPanel();
        } else {
            evento(e.id + ": no se puede activar (estado " + e.estado + ")");
        }
    }



    static void iniciarWeb() throws IOException {
        int puerto = Integer.parseInt(System.getenv().getOrDefault("PORT", "8080"));
        HttpServer http = HttpServer.create(new InetSocketAddress(puerto), 0);
        http.createContext("/", ex -> responder(ex, 200, "text/html; charset=utf-8", leerRecurso("/panel.html")));
        http.createContext("/api/estado", ex ->
                responder(ex, 200, "application/json; charset=utf-8", json().getBytes(StandardCharsets.UTF_8)));
        http.createContext("/api/orden", ex -> {
            if (!ex.getRequestMethod().equals("POST")) { responder(ex, 405, "text/plain", "POST".getBytes()); return; }
            Map<String, String> q = consulta(ex.getRequestURI().getRawQuery());
            String r = ordenar(q.getOrDefault("accion", ""), q.getOrDefault("ws", ""), q.getOrDefault("segundos", ""));
            responder(ex, r.equals("OK") ? 200 : 400, "text/plain; charset=utf-8", r.getBytes(StandardCharsets.UTF_8));
        });

        rutasApi(http); 
        http.setExecutor(Executors.newCachedThreadPool());
        http.start();
        System.out.println("Panel web en el puerto " + puerto);
    }

    static void responder(HttpExchange ex, int codigo, String tipo, byte[] cuerpo) throws IOException {
        ex.getResponseHeaders().set("Content-Type", tipo);
        ex.getResponseHeaders().set("Cache-Control", "no-store");
        ex.sendResponseHeaders(codigo, cuerpo.length);
        ex.getResponseHeaders().set("Access-Control-Allow-Origin", "*"); 
        try (OutputStream os = ex.getResponseBody()) { os.write(cuerpo); }
    }
    
    static byte[] leerRecurso(String ruta) throws IOException {
        try (InputStream in = WM_Central.class.getResourceAsStream(ruta)) {
            return in == null ? "Falta panel.html".getBytes(StandardCharsets.UTF_8) : in.readAllBytes();
        }
    }
    
    static Map<String, String> consulta(String q) {
        Map<String, String> m = new HashMap<>();
        if (q == null) return m;
        for (String par : q.split("&")) {
            String[] kv = par.split("=", 2);
            if (kv.length == 2) m.put(kv[0], java.net.URLDecoder.decode(kv[1], StandardCharsets.UTF_8));
        }
        return m;
    }

    static void parar(Estacion e) {
        if (!e.estado.equals("REGANDO")) { evento("No hay ningún riego que parar en " + e.id); return; }
        enviarKafka("ws-ordenes", e.id, e.id + "#STOP");
        evento("Riego de " + e.id + " detenido por CENTRAL");
        e.estado = "DISPONIBLE"; e.caudal = 0; e.volumen = 0; e.operario = "-";
        mostrarPanel();
    }
    
    static String esc(String s) { return s.replace("\\", "\\\\").replace("\"", "\\\""); }
    
    static String json() {
        StringBuilder sb = new StringBuilder("{\"estaciones\":[");
        boolean primero = true;
        for (Estacion e : new TreeMap<>(estaciones).values()) {
            if (!primero) sb.append(',');
            primero = false;
            sb.append("{\"id\":\"").append(esc(e.id)).append("\",\"ubicacion\":\"").append(esc(e.ubicacion))
              .append("\",\"estado\":\"").append(e.estado)
              .append("\",\"caudal\":").append(String.format(Locale.US, "%.1f", e.caudal))
              .append(",\"volumen\":").append(String.format(Locale.US, "%.1f", e.volumen))
              .append(",\"operario\":\"").append(esc(e.operario)).append("\"}");
        }
        sb.append("],\"eventos\":[");
        primero = true;
        for (String ev : eventos) {
            if (!primero) sb.append(',');
            primero = false;
            sb.append('"').append(esc(ev)).append('"');
        }
        return sb.append("]}").toString();
    }

    static void registrarInicioRiego(String ws, String operario, int prevista) {
        String sql = "INSERT INTO riegos (estacion, operario, inicio, duracion_prevista, estado) "
                   + "VALUES (?, ?, datetime('now','localtime'), ?, 'EN_CURSO')";
        try (Connection c = DriverManager.getConnection(DB_URL); PreparedStatement ps = c.prepareStatement(sql)) {
            ps.setString(1, ws); ps.setString(2, operario); ps.setInt(3, prevista);
            ps.executeUpdate();
        } catch (SQLException ex) { System.out.println("Error BD: " + ex.getMessage()); }
    }

    static void registrarFinRiego(String ws, double volumen, int duracion) {
        String sql = "UPDATE riegos SET fin = datetime('now','localtime'), volumen = ?, duracion = ?, estado = 'FINALIZADO' "
                   + "WHERE id = (SELECT id FROM riegos WHERE estacion = ? AND estado = 'EN_CURSO' ORDER BY id DESC LIMIT 1)";
        try (Connection c = DriverManager.getConnection(DB_URL); PreparedStatement ps = c.prepareStatement(sql)) {
            ps.setDouble(1, volumen); ps.setInt(2, duracion); ps.setString(3, ws);
            ps.executeUpdate();
        } catch (SQLException ex) { System.out.println("Error BD: " + ex.getMessage()); }
    }

    static String listaTexto() {
        StringBuilder sb = new StringBuilder();
        for (Estacion e : new TreeMap<>(estaciones).values()) {
            if (sb.length() > 0) sb.append(';');
            sb.append(e.id).append(',').append(e.ubicacion).append(',').append(e.estado);
        }
        return sb.toString();
    }


 static final String JSON = "application/json; charset=utf-8";

    static String s(String v) { return v == null ? "null" : "\"" + esc(v) + "\""; }
    static String n1(double v) { return String.format(Locale.US, "%.1f", v); }

    static String jsonEstaciones() {
        StringBuilder sb = new StringBuilder("[");
        boolean primero = true;
        for (Estacion e : new TreeMap<>(estaciones).values()) {
            if (!primero) sb.append(',');
            primero = false;
            sb.append(jsonEstacion(e));
        }
        return sb.append("]").toString();
    }

    static String jsonOperarios() {
        StringBuilder sb = new StringBuilder("[");
        try (Connection c = DriverManager.getConnection(DB_URL);
             Statement st = c.createStatement();
             ResultSet rs = st.executeQuery("SELECT id FROM operarios ORDER BY id")) {
            boolean primero = true;
            while (rs.next()) {
                String id = rs.getString("id");
                String estacion = "-";
                for (Estacion e : estaciones.values())
                    if (e.estado.equals("REGANDO") && id.equals(e.operario)) estacion = e.id;
                if (!primero) sb.append(',');
                primero = false;
                sb.append("{\"id\":").append(s(id))
                  .append(",\"estado\":").append(s(estacion.equals("-") ? "LIBRE" : "REGANDO"))
                  .append(",\"estacion\":").append(s(estacion)).append("}");
            }
        } catch (SQLException ex) { System.out.println("Error BD: " + ex.getMessage()); }
        return sb.append("]").toString();
    }

    static String jsonRiegos(String estado) {
        String sql = "SELECT id, estacion, operario, inicio, fin, duracion_prevista, duracion, volumen, estado FROM riegos"
                   + (estado.isEmpty() ? "" : " WHERE estado = ?") + " ORDER BY id DESC LIMIT 50";
        StringBuilder sb = new StringBuilder("[");
        try (Connection c = DriverManager.getConnection(DB_URL); PreparedStatement ps = c.prepareStatement(sql)) {
            if (!estado.isEmpty()) ps.setString(1, estado);
            try (ResultSet rs = ps.executeQuery()) {
                boolean primero = true;
                while (rs.next()) {
                    if (!primero) sb.append(',');
                    primero = false;
                    sb.append("{\"id\":").append(rs.getInt("id"))
                      .append(",\"estacion\":").append(s(rs.getString("estacion")))
                      .append(",\"operario\":").append(s(rs.getString("operario")))
                      .append(",\"inicio\":").append(s(rs.getString("inicio")))
                      .append(",\"fin\":").append(s(rs.getString("fin")))
                      .append(",\"duracion_prevista\":").append(rs.getInt("duracion_prevista"))
                      .append(",\"duracion\":").append(rs.getInt("duracion"))
                      .append(",\"volumen\":").append(n1(rs.getDouble("volumen")))
                      .append(",\"estado\":").append(s(rs.getString("estado"))).append("}");
                }
            }
        } catch (SQLException ex) { System.out.println("Error BD: " + ex.getMessage()); }
        return sb.append("]").toString();
    }

    static void rutasApi(HttpServer http) {
        rutaEstaciones(http);
        http.createContext("/api/operarios", ex ->
                responder(ex, 200, JSON, jsonOperarios().getBytes(StandardCharsets.UTF_8)));
        http.createContext("/api/riegos", ex -> {
            Map<String, String> q = consulta(ex.getRequestURI().getRawQuery());
            responder(ex, 200, JSON, jsonRiegos(q.getOrDefault("estado", "")).getBytes(StandardCharsets.UTF_8));
        });
        http.createContext("/api/eventos", ex -> {
            Map<String, String> q = consulta(ex.getRequestURI().getRawQuery());
            int limite = 50;
            try { limite = Integer.parseInt(q.getOrDefault("limite", "50")); } catch (NumberFormatException ignored) { }
            responder(ex, 200, JSON, Auditoria.ultimosJson(limite).getBytes(StandardCharsets.UTF_8));
        });
    }



    // === PEGAR DENTRO DE LA CLASE WM_Central (junto a lo del paso anterior) ===

    // Clave que debe enviar WM_W en la cabecera X-API-Key para escribir en la API (variable de entorno API_KEY).
    static final String API_KEY = System.getenv().getOrDefault("API_KEY", "wm-clave-dev");

    static String ipDe(HttpExchange ex) { return ex.getRemoteAddress().getAddress().getHostAddress(); }

    static boolean autorizado(HttpExchange ex) {
        String k = ex.getRequestHeaders().getFirst("X-API-Key");
        boolean ok = k != null && java.security.MessageDigest.isEqual(
                k.getBytes(StandardCharsets.UTF_8), API_KEY.getBytes(StandardCharsets.UTF_8));
        if (!ok) Auditoria.aviso("WM_W", "-", ipDe(ex), "API_NO_AUTORIZADA",
                ex.getRequestMethod() + " " + ex.getRequestURI().getPath());
        return ok;
    }

    // Lee un campo sencillo de un JSON plano: {"ciudad":"Alicante","temp":-1.5,"lluvia":true}
    static String campo(String json, String nombre) {
        java.util.regex.Matcher m = java.util.regex.Pattern
                .compile("\"" + nombre + "\"\\s*:\\s*(?:\"([^\"]*)\"|(-?[0-9.]+|true|false))").matcher(json);
        if (!m.find()) return null;
        return m.group(1) != null ? m.group(1) : m.group(2);
    }

    // WM_W avisa de una alerta climática: si la estación está libre se bloquea ya; si riega, el riego termina
    // con normalidad y se bloquea al recibir el FIN (ver el cambio en procesarEstado).
    static void activarAlerta(Estacion e, String cuerpo, String ip) {
        String motivo = campo(cuerpo, "motivo");
        String ciudad = campo(cuerpo, "ciudad");
        boolean nueva = !e.alerta;
        e.alertaMotivo = motivo == null ? "alerta climatica" : motivo;
        if (ciudad != null) e.ciudad = ciudad;
        e.alerta = true;
        if (nueva) {
            evento("Alerta climatica en " + e.id + ": " + e.alertaMotivo);
            Auditoria.aviso("WM_W", e.id, ip, "ALERTA_CLIMA", e.alertaMotivo);
        }
        synchronized (e) {
            if (e.estado.equals("DISPONIBLE")) bloquearPorClima(e);
        }
    }

    static void bloquearPorClima(Estacion e) {
        e.estado = "FUERA_DE_SERVICIO";
        e.caudal = 0; e.volumen = 0; e.operario = "-";
        e.bloqueoPorClima = true;
        enviarKafka("ws-ordenes", e.id, e.id + "#BLOCK");
        evento(e.id + " fuera de servicio por clima");
        Auditoria.aviso("CENTRAL", e.id, "-", "BLOQUEO", "fuera de servicio por alerta climatica");
        mostrarPanel();
    }

    // WM_W cancela la alerta: solo se reactiva si el bloqueo lo causó el clima (no uno hecho a mano desde el panel).
    static void cancelarAlerta(Estacion e, String ip) {
        if (!e.alerta) return;
        e.alerta = false;
        e.alertaMotivo = "-";
        evento("Alerta climatica cancelada en " + e.id);
        Auditoria.info("WM_W", e.id, ip, "ALERTA_CANCELADA", "clima favorable");
        synchronized (e) {
            if (e.bloqueoPorClima && e.estado.equals("FUERA_DE_SERVICIO")) {
                e.estado = "DISPONIBLE";
                enviarKafka("ws-ordenes", e.id, e.id + "#ACTIVATE");
                evento(e.id + " reactivada: clima favorable");
                Auditoria.info("CENTRAL", e.id, "-", "ACTIVACION", "reactivada al cancelarse la alerta climatica");
                mostrarPanel();
            }
            e.bloqueoPorClima = false;
        }
    }

    // WM_W informa del clima actual (solo para mostrarlo; no se audita porque llega cada pocos segundos).
    static void actualizarClima(Estacion e, String cuerpo) {
        String c = campo(cuerpo, "ciudad");
        if (c != null) e.ciudad = c;
        String t = campo(cuerpo, "temp");
        if (t != null) { try { e.temp = Double.parseDouble(t); } catch (NumberFormatException ignored) { } }
        String ll = campo(cuerpo, "lluvia");
        if (ll != null) e.lluvia = ll.equals("true");
    }


  // === PEGAR DENTRO DE LA CLASE WM_Central ===

    // Revocación de claves de una estación (POST /api/estaciones/{id}/restaurar-claves).
    // La estación queda FUERA_DE_SERVICIO, pierde su clave de sesión y tiene que autenticarse de nuevo.
    static void restaurarClaves(Estacion e, String ip) {
        synchronized (e) {
            if (!e.estado.equals("DESCONECTADA")) bloquear(e);   // para y bloquea; la orden aún va con la clave vieja
        }
        Autenticacion.revocar(e.id, ip);
        evento("Claves de " + e.id + " revocadas: debe autenticarse de nuevo");
        mostrarPanel();
    }

    // SUSTITUYE a la jsonEstacion anterior: añade claveActiva y clavesRevocadas.
    static String jsonEstacion(Estacion e) {
        return "{\"id\":" + s(e.id) + ",\"ubicacion\":" + s(e.ubicacion) + ",\"estado\":" + s(e.estado)
             + ",\"caudal\":" + n1(e.caudal) + ",\"volumen\":" + n1(e.volumen)
             + ",\"operario\":" + s(e.operario)
             + ",\"ciudad\":" + s(e.ciudad)
             + ",\"temp\":" + (Double.isNaN(e.temp) ? "null" : n1(e.temp))
             + ",\"lluvia\":" + e.lluvia
             + ",\"alerta\":" + e.alerta
             + ",\"alertaMotivo\":" + s(e.alertaMotivo)
             + ",\"bloqueoPorClima\":" + e.bloqueoPorClima
             + ",\"claveActiva\":" + Autenticacion.claves.containsKey(e.id)
             + ",\"clavesRevocadas\":" + Autenticacion.revocadas.contains(e.id) + "}";
    }

    // SUSTITUYE a la rutaEstaciones anterior: añade POST .../restaurar-claves.
    static void rutaEstaciones(HttpServer http) {
        http.createContext("/api/estaciones", ex -> {
            String metodo = ex.getRequestMethod();
            String resto = ex.getRequestURI().getPath().substring("/api/estaciones".length());   // "", "/WS-01", "/WS-01/alerta"

            if (metodo.equals("GET")) {
                if (resto.isEmpty() || resto.equals("/")) {
                    responder(ex, 200, JSON, jsonEstaciones().getBytes(StandardCharsets.UTF_8));
                    return;
                }
                Estacion e = estaciones.get(resto.substring(1));
                if (e == null) responder(ex, 404, JSON, "{\"error\":\"estacion inexistente\"}".getBytes(StandardCharsets.UTF_8));
                else responder(ex, 200, JSON, jsonEstacion(e).getBytes(StandardCharsets.UTF_8));
                return;
            }

            if (metodo.equals("PUT") || metodo.equals("DELETE") || metodo.equals("POST")) {
                if (!autorizado(ex)) { responder(ex, 401, JSON, "{\"error\":\"no autorizado\"}".getBytes(StandardCharsets.UTF_8)); return; }
                String[] p = resto.split("/");                       // ["", "WS-01", "alerta"]
                if (p.length != 3) { responder(ex, 404, JSON, "{\"error\":\"ruta desconocida\"}".getBytes(StandardCharsets.UTF_8)); return; }
                Estacion e = estaciones.get(p[1]);
                if (e == null) { responder(ex, 404, JSON, "{\"error\":\"estacion inexistente\"}".getBytes(StandardCharsets.UTF_8)); return; }
                String cuerpo = new String(ex.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);

                if (p[2].equals("alerta") && metodo.equals("PUT")) activarAlerta(e, cuerpo, ipDe(ex));
                else if (p[2].equals("alerta") && metodo.equals("DELETE")) cancelarAlerta(e, ipDe(ex));
                else if (p[2].equals("clima") && metodo.equals("PUT")) actualizarClima(e, cuerpo);
                else if (p[2].equals("restaurar-claves") && metodo.equals("POST")) restaurarClaves(e, ipDe(ex));
                else { responder(ex, 405, JSON, "{\"error\":\"metodo no permitido\"}".getBytes(StandardCharsets.UTF_8)); return; }
                responder(ex, 200, JSON, jsonEstacion(e).getBytes(StandardCharsets.UTF_8));
                return;
            }
            responder(ex, 405, "text/plain", "metodo no permitido".getBytes());
        });
    }
// === FIN ===




    }
