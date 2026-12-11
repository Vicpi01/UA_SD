import java.io.*;
import java.net.*;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;
import java.util.concurrent.*;
import java.time.Duration;
import java.util.function.BiConsumer;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;


public class WM_WS_E {
    private static final String SER = "org.apache.kafka.common.serialization.StringSerializer";
    private static final String DES = "org.apache.kafka.common.serialization.StringDeserializer";

    private volatile String id;
    private volatile String secreto;
    private volatile byte[] claveSesion;
    private volatile long versionClave = -1;
    private String estado = "DISPONIBLE";
    private boolean riego;
    private int caudal;
    private double volumen;
    private volatile boolean fuga;
    private boolean bloqueada;
    private volatile boolean sinMonitor = true; // true mientras no haya conexión con el Monitor: la estación está AVERIADA
    private String operario = "-";
    private int segundosObjetivo;
    private int segundosTranscurridos;

    private final String broker; // null = sin Kafka (modo local)
    private KafkaProducer<String, String> productor;
    private boolean kafkaIniciado;
    private volatile String operarioManual; // operario de la última petición hecha desde la consola
    private final Random azar = new Random();
    private final ConcurrentLinkedQueue<String> comandos = new ConcurrentLinkedQueue<>();
    private final ConcurrentLinkedQueue<String> ordenes = new ConcurrentLinkedQueue<>();

    WM_WS_E(String broker) {
        this.broker = broker;
    }

    public String getId() { return id; }
    public String getEstado() { return estado; }
    public boolean estaRegando() { return riego; }
    public int getCaudal() { return caudal; }
    public double getVolumen() { return volumen; }
    public boolean hayFuga() { return fuga; }

    private static String formato(double v) {
        return String.format(Locale.US, "%.1f", v);
    }

    private void recalcularEstado() {
        if (riego) estado = "REGANDO";
        else if (sinMonitor) estado = "AVERIADA";
        else if (fuga) estado = "FUGA";
        else if (bloqueada) estado = "FUERA_DE_SERVICIO";
        else estado = "DISPONIBLE";
    }

    // ---------- Persistencia del riego en curso ----------
    // Cada segundo de riego se guarda en disco. Si el Engine se cae (crash) en mitad de un riego, al volver
    // a arrancar encuentra el fichero y envía a CENTRAL el estado final de lo que ya se había regado.
    // El directorio se puede cambiar con la variable de entorno WS_STATE_DIR (por defecto /data).

    private Path ficheroRiego() {
        return Path.of(System.getenv().getOrDefault("WS_STATE_DIR", "/data"), "riego-" + id + ".txt");
    }

    private void guardarRiego() {
        try {
            Path f = ficheroRiego();
            Files.createDirectories(f.getParent());
            Files.writeString(f, operario + "#" + segundosTranscurridos + "#" + formato(volumen) + "\n");
        } catch (Exception e) {
            // sin disco no se puede guardar, pero el riego sigue funcionando
        }
    }

    private void borrarRiego() {
        try {
            Files.deleteIfExists(ficheroRiego());
        } catch (Exception e) {
            // nada que hacer
        }
    }

    private void recuperarRiegoPendiente() {
        if (riego) return;   // hay un riego en marcha en memoria: el fichero no es de una caída
        try {
            Path f = ficheroRiego();
            if (!Files.exists(f)) return;
            String[] c = Files.readString(f).trim().split("#");   // operario # segundos # volumen
            if (c.length >= 3) {
                publicar("ws-estado", id, id + "#FIN#" + c[2] + "#" + c[1] + "#" + c[0]);
                System.out.println("Riego interrumpido por una caída recuperado: " + c[2] + " L en " + c[1]
                        + " s (operario " + c[0] + "). Estado final enviado a CENTRAL.");
            }
            Files.deleteIfExists(f);
        } catch (Exception e) {
            System.out.println("No se pudo recuperar el riego pendiente: " + e.getMessage());
        }
    }

    private void iniciarRiego(String op, int segundos) {
        if (riego) {
            System.out.println("Orden START ignorada: ya hay un riego en curso");
            return;
        }
        if (fuga || bloqueada || sinMonitor) {
            System.out.println("Orden START rechazada (fuga, estación bloqueada o averiada)");
            publicar("ws-estado", id, id + "#FIN#0.0#0#" + op);
            return;
        }
        riego = true;
        operario = op;
        segundosObjetivo = segundos;
        segundosTranscurridos = 0;
        volumen = 0;
        caudal = 10 + azar.nextInt(6); // entre 10 y 15 L/min
        recalcularEstado();
        System.out.println("Riego iniciado para " + op + " durante " + segundos + " s");
        guardarRiego();
        mostrarEstado();
    }

    // Termina el riego en curso (por tiempo, parada o fuga) y se lo comunica a CENTRAL con un FIN.
    private void terminarRiego(String motivo) {
        if (!riego) return;
        riego = false;
        publicar("ws-estado", id, id + "#FIN#" + formato(volumen) + "#" + segundosTranscurridos + "#" + operario);
        borrarRiego();
        System.out.println("Riego terminado (" + motivo + "): " + formato(volumen) + " L en " + segundosTranscurridos + " s");
        caudal = 0;
        operario = "-";
        recalcularEstado();
        mostrarEstado();
    }

    private void detectarFuga() {
        fuga = true;
        terminarRiego("fuga detectada");
        recalcularEstado();
    }

    private void arreglarFuga() {
        fuga = false;
        recalcularEstado();
    }

    // Respuesta al Monitor: KO mientras exista una fuga.
    private String comprobarSalud() {
        return fuga ? "KO" : "OK";
    }

    private void mostrarEstado() {
        System.out.printf("WS %s | %s | caudal: %d L/min | volumen: %.2f L | operario: %s%n", id == null ? "sin ID" : id, estado, caudal, volumen, operario);
    }

    private void iniciarReloj() {
        ScheduledExecutorService reloj = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r);
            t.setDaemon(true);
            return t;
        });
        reloj.scheduleAtFixedRate(this::tick, 1, 1, TimeUnit.SECONDS);
    }

    private void tick() {
        try {
            if (id == null) {
                return; // aún no conoce su ID (el Monitor no ha conectado)
            }
            String anterior = estado;
            recalcularEstado();
            if (!riego && !anterior.equals(estado)) mostrarEstado();   // p. ej. pasa a AVERIADA al caerse el Monitor
            procesarComandos();
            procesarOrdenes();
            if (riego && sinMonitor) {
                // Sin Monitor no hay clave de sesión: CENTRAL ya no puede mandar órdenes (ni un STOP) a esta estación.
                // Por seguridad se detiene el riego; el estado guardado en disco se envía a CENTRAL al reconectar.
                riego = false;
                caudal = 0;
                operario = "-";
                System.out.println("Riego detenido: la estación perdió la conexión con el Monitor (se informará a CENTRAL al reconectar).");
                recalcularEstado();
                mostrarEstado();
            }
            if (riego) {
                segundosTranscurridos++;
                volumen += caudal / 60.0;
                publicar("ws-estado", id, id + "#RIEGO#" + caudal + "#" + formato(volumen) + "#" + operario);
                guardarRiego();
                mostrarEstado();
                if (segundosTranscurridos >= segundosObjetivo) terminarRiego("tiempo cumplido");
            }
        } catch (Exception e) {
            System.out.println("Error en el Engine: " + e.getMessage());
        }
    }

    private void procesarOrdenes() {
        String orden;
        while ((orden = ordenes.poll()) != null) {
            String[] c = orden.split("#");
            switch (c[1]) {
                case "START" -> {
                    int segundos = 30;
                    try { if (c.length >= 4) segundos = Integer.parseInt(c[3]); }
                    catch (NumberFormatException e) { /* se queda la duración por defecto */ }
                    iniciarRiego(c.length >= 3 ? c[2] : "CENTRAL", segundos);
                }
                case "STOP" -> terminarRiego("orden de CENTRAL");
                case "BLOCK" -> {
                    bloqueada = true;
                    terminarRiego("estación bloqueada");
                    recalcularEstado();
                    System.out.println("Estación fuera de servicio por orden de CENTRAL");
                    mostrarEstado();
                }
                case "ACTIVATE" -> {
                    bloqueada = false;
                    recalcularEstado();
                    System.out.println("Estación activada por CENTRAL");
                    mostrarEstado();
                }
                default -> System.out.println("Orden desconocida: " + orden);
            }
        }
    }

    private void leerComandos() {
        Thread teclado = new Thread(() -> {
            try {
                BufferedReader consola = new BufferedReader(new InputStreamReader(System.in));
                String comando;
                while ((comando = consola.readLine()) != null) {
                    comandos.add(comando.trim().toUpperCase());
                }
            } catch (IOException e) {
                System.out.println("No se pudo leer la consola: " + e.getMessage());
            }
        });
        teclado.setDaemon(true);
        teclado.start();
        System.out.println("Comandos del Engine: R [operario] [segundos] regar (lo autoriza CENTRAL), P parar, KO fuga, OK recuperar, ESTADO");
    }

    private void procesarComandos() {
        String linea;
        while ((linea = comandos.poll()) != null) {
            String[] p = linea.split("\\s+");
            switch (p[0]) {
                case "R" -> solicitarRiego(p.length > 1 ? p[1] : "FO-01", p.length > 2 ? p[2] : null);
                case "P" -> terminarRiego("parada manual");
                case "KO", "K" -> detectarFuga();
                case "OK", "O" -> arreglarFuga();
                case "ESTADO" -> { }
                default -> System.out.println("Comandos: R [operario] [segundos], P parar, KO fuga, OK recuperar, ESTADO");
            }
            mostrarEstado();
        }
    }

    // El riego manual pasa por CENTRAL como el de cualquier operario; el START llega después por ws-ordenes.
    private void solicitarRiego(String op, String segundos) {
        if (sinMonitor) { System.out.println("ESTACIÓN AVERIADA: sin conexión con el Monitor. No se admiten riegos, ni manuales."); return; }
        if (riego) { System.out.println("Ya hay un riego en curso"); return; }
        if (fuga || bloqueada) { System.out.println("La estación no admite riegos (" + estado + ")"); return; }
        if (productor == null) {
            System.out.println("Sin conexión con CENTRAL (Kafka): no se puede solicitar el riego");
            return;
        }
        operarioManual = op;
        String extra = (segundos != null && segundos.matches("\\d+")) ? "#" + segundos : "";
        publicar("fo-peticiones", op, op + "#" + id + extra);
        System.out.println("Petición enviada a CENTRAL como " + op + ". Esperando autorización...");
    }

    // El Engine comprueba el paquete del Monitor y actualiza la clave cuando cambia.
    private void actualizarClaveSesion(String versionTexto, String desafio, String claveCifrada) throws IOException {
        long versionRecibida;
        try {
            versionRecibida = Long.parseLong(versionTexto);
        } catch (NumberFormatException e) {
            throw new IOException("El Monitor envió una versión de clave no válida");
        }

        if (versionRecibida < versionClave) {
            throw new IOException("El Monitor envió una clave de sesión antigua");
        }
        if (versionRecibida == versionClave && claveSesion != null) {
            return;
        }

        try {
            String version = Long.toString(versionRecibida);
            byte[] claveEnvoltorio = Cripto.claveEnvoltorio(secreto, desafio + "#" + version);
            String claveEnBase64 = Cripto.descifrar(claveEnvoltorio, claveCifrada, id + "#" + version);
            byte[] claveNueva = Cripto.deB64(claveEnBase64);
            if (claveNueva.length != 32) {
                throw new IOException("La clave de sesión no tiene el tamaño esperado");
            }
            claveSesion = claveNueva;
            versionClave = versionRecibida;
        } catch (RuntimeException e) {
            throw new IOException("No se pudo preparar o descifrar la clave de sesión", e);
        }
    }

    // Descifra una orden de CENTRAL. Si coincide con una rotación, espera a recibir la nueva clave.
    private String descifrarOrden(String idMensaje, String valorCifrado) {
        if (idMensaje == null || !idMensaje.equals(id)) {
            System.out.println("Kafka: se ignoró una orden dirigida a otra estación");
            return null;
        }

        for (int intento = 0; intento < 5; intento++) {
            byte[] claveActual = claveSesion;
            if (claveActual != null) {
                try {
                    return Cripto.descifrar(claveActual, valorCifrado, id);
                } catch (SecurityException e) {
                    // Puede llegar justo cuando el Monitor está actualizando la clave del Engine.
                }
            }

            try {
                Thread.sleep(200);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return null;
            }
        }

        System.out.println("Kafka: se descartó una orden que no se pudo descifrar");
        return null;
    }

    // Cifra los estados de la WS antes de publicarlos en el topic de CENTRAL.
    private void publicar(String topic, String clave, String valor) {
        if (productor == null) {
            return;
        }

        String valorPublicado = valor;
        if (topic.equals("ws-estado")) {
            byte[] claveActual = claveSesion;
            if (claveActual == null) {
                if (!sinMonitor) {
                    System.out.println("Kafka: no se publicó el estado porque falta la clave de sesión");
                }
                return;
            }
            valorPublicado = Cripto.cifrar(claveActual, valor, id);
        }

        try {
            productor.send(new ProducerRecord<>(topic, clave, valorPublicado));
        } catch (Exception e) {
            System.out.println("Imposible conectar con CENTRAL (Kafka): " + e.getMessage());
        }
    }
    // Se llama una vez, cuando el Monitor le ha dado su ID.
    private void iniciarKafka() {
        if (broker == null || kafkaIniciado) return;
        kafkaIniciado = true;

        Properties pp = new Properties();
        pp.put("bootstrap.servers", broker);
        pp.put("key.serializer", SER);
        pp.put("value.serializer", SER);
        pp.put("max.block.ms", "3000");
        productor = new KafkaProducer<>(pp);

        // Grupo propio y único en cada arranque: recibe todas las órdenes nuevas y no repite las antiguas.
        String grupo = "engine-" + id + "-" + System.currentTimeMillis();

        Thread hiloOrdenes = new Thread(() -> escuchar("ws-ordenes", grupo, (clave, valor) -> {
            String orden = descifrarOrden(clave, valor);
            if (orden != null) {
                String[] campos = orden.split("#");
                if (campos.length >= 2 && campos[0].equals(id)) {
                    ordenes.add(orden);
                }
            }
        }));
        hiloOrdenes.setDaemon(true);
        hiloOrdenes.start();

        // Para enseñar la respuesta de CENTRAL (OK / KO) a las peticiones hechas desde la consola.
        Thread hiloRespuestas = new Thread(() -> escuchar("fo-respuestas", grupo + "-r", (clave, valor) -> {
            String[] v = valor.split("#");
            String op = operarioManual;
            if (op != null && op.equals(clave) && v.length >= 2 && (v[1].equals("OK") || v[1].equals("KO"))) {
                System.out.println("CENTRAL -> " + valor);
            }
        }));
        hiloRespuestas.setDaemon(true);
        hiloRespuestas.start();
        System.out.println("Kafka: conectado a " + broker);
    }

    private void escuchar(String topic, String grupo, BiConsumer<String, String> accion) {
        Properties pc = new Properties();
        pc.put("bootstrap.servers", broker);
        pc.put("group.id", grupo);
        pc.put("key.deserializer", DES);
        pc.put("value.deserializer", DES);
        pc.put("auto.offset.reset", "latest");
        pc.put("enable.auto.commit", "false");
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(pc)) {
            consumer.subscribe(List.of(topic));
            while (consumer.assignment().isEmpty()) consumer.poll(Duration.ofMillis(200));
            for (var tp : consumer.assignment()) consumer.position(tp);   // fija el punto de lectura
            while (true) {
                for (ConsumerRecord<String, String> r : consumer.poll(Duration.ofMillis(500))) {
                    accion.accept(r.key(), r.value());
                }
            }
        } catch (Exception e) {
            System.out.println("Imposible conectar con CENTRAL (Kafka): " + e.getMessage());
        }
    }

    public static void main(String[] args) {
        if (args.length == 0) {
            System.out.println("Uso: WM_WS_E [brokerHost:puerto] <hostMonitor> <puertoMonitor>");
            return;
        }

        String broker = args.length >= 3 ? args[0] : null;
        String hostMonitor = args.length == 1 ? "localhost" : args[args.length - 2];
        int puertoMonitor;
        try {
            puertoMonitor = Integer.parseInt(args[args.length - 1]);
        } catch (NumberFormatException e) {
            System.out.println("El puerto del Monitor debe ser un número");
            return;
        }
        if (broker == null) System.out.println("Sin broker de Kafka: el Engine funciona en modo local");

        WM_WS_E engine = new WM_WS_E(broker);
        engine.leerComandos();
        engine.iniciarReloj();

        int fallos = 0;   // intentos seguidos sin poder conectar con el Monitor
        while (true) {
            try (Socket socket = new Socket(hostMonitor, puertoMonitor);
                 BufferedReader in = new BufferedReader(new InputStreamReader(socket.getInputStream()));
                 PrintWriter out = new PrintWriter(socket.getOutputStream(), true)) {

                out.println("CONECTAR");
                String identificacion = in.readLine();
                if (identificacion == null || !identificacion.startsWith("ID#")) {
                    throw new IOException("Monitor rechazó la conexión: " + identificacion);
                }
                String[] campos = identificacion.split("#", 6);
                if (campos.length != 6) {
                    throw new IOException("El Monitor no envió todos los datos de sesión");
                }

                engine.id = campos[1];
                engine.claveSesion = null;
                engine.versionClave = -1;
                engine.secreto = RegistroWS.registrar(engine.id, campos[2]);
                if (engine.secreto == null) {
                    throw new IOException("El Engine no pudo obtener el secreto de Registry");
                }
                engine.actualizarClaveSesion(campos[3], campos[4], campos[5]);
                engine.sinMonitor = false;
                fallos = 0;
                System.out.println("Conectado al Monitor: " + engine.id);
                engine.iniciarKafka();
                engine.recuperarRiegoPendiente();
                engine.recalcularEstado();
                engine.mostrarEstado();
                String mensaje;
                while ((mensaje = in.readLine()) != null) {
                    if (mensaje.startsWith("SALUD#")) {
                        String[] datosSalud = mensaje.split("#", 5);
                        if (datosSalud.length != 5 || !datosSalud[1].equals(engine.id)) {
                            throw new IOException("El Monitor envió una solicitud SALUD no válida");
                        }
                        engine.actualizarClaveSesion(datosSalud[2], datosSalud[3], datosSalud[4]);
                        out.println(engine.comprobarSalud());
                    }
                }
                engine.claveSesion = null;
                engine.versionClave = -1;
                engine.sinMonitor = true;
                System.out.println("ESTACIÓN AVERIADA: el Monitor ha cerrado la conexión");
            } catch (IOException e) {
                engine.claveSesion = null;
                engine.versionClave = -1;
                engine.sinMonitor = true;
                fallos++;
                // Se avisa al caer y luego cada 15 intentos, para no tapar las líneas del riego en curso.
                if (fallos == 1 || fallos % 15 == 0) {
                    System.out.println("ESTACIÓN AVERIADA: no se pudo conectar con el Monitor (" + e.getMessage() + "). Se sigue intentando...");
                }
            }

            try {
                Thread.sleep(2000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
        }
    }
}