import java.io.*;
import java.net.*;
import java.util.Arrays;

/*
El Monitor mantiene el servidor al que se conecta el Engine y una conexión
TCP con CENTRAL. Recibe del Engine el estado de salud de la estación y envía
a CENTRAL el registro, los latidos y los avisos de avería o recuperación.
*/
public class WM_WS_M {
    private final String id;
    private final String ubicacion;
    private final int puertoMonitor;
    private final String hostCentral;
    private final int puertoCentral;

    private Socket socketCentral;
    private InputStream inCentral;
    private OutputStream outCentral;
    private String secreto;
    private byte[] claveSesion;
    private long versionClave;
    private String paqueteClaveEngine;
    private boolean enAveria = true;
    private boolean averiaAvisada;

    // Menú de consola: la opción 1 pide registrarse en WM_Registry y autenticarse de nuevo en CENTRAL.
    // Con WS_INICIO_MANUAL=true el Monitor no se registra al arrancar: espera a que se elija la opción 1.
    private volatile boolean reautenticarSolicitado;
    private volatile boolean conectado;
    private volatile boolean revocadaPorCentral;   // CENTRAL ha revocado la clave: hay que pedir la reautenticación desde el menú
    private final boolean inicioManual = "true".equalsIgnoreCase(System.getenv().getOrDefault("WS_INICIO_MANUAL", "false"));

    WM_WS_M(String id, String ubicacion, int puertoMonitor, String hostCentral, int puertoCentral) {
        this.id = id;
        this.ubicacion = ubicacion;
        this.puertoMonitor = puertoMonitor;
        this.hostCentral = hostCentral;
        this.puertoCentral = puertoCentral;
    }

    /*
    Intercambia mensajes de CENTRAL respetando las tramas y el cifrado de sesión.
    */
    private String intercambiar(String mensaje) throws IOException {
        String mensajeEnviado = mensaje;
        if (claveSesion != null) {
            mensajeEnviado = Cripto.cifrar(claveSesion, mensaje, id);
        }

        Trama.enviar(inCentral, outCentral, mensajeEnviado);
        String respuesta = Trama.recibir(inCentral, outCentral);
        if (respuesta == null) {
            throw new EOFException("Central ha cerrado la conexión");
        }

        if (claveSesion != null) {
            if (respuesta.startsWith("REVOKED#")) {
                revocadaPorCentral = true;
                throw new IOException("CENTRAL ha revocado la clave de sesión");
            }
            try {
                respuesta = Cripto.descifrar(claveSesion, respuesta, id);
            } catch (SecurityException e) {
                throw new IOException("La respuesta de CENTRAL no se pudo descifrar", e);
            }
        }
        return respuesta;
    }

    /*
    Obtiene el secreto en Registry, responde al desafío de CENTRAL y registra
    la estación de forma cifrada después de recibir la clave de sesión.
    */
    private boolean conectarCentral() {
        secreto = RegistroWS.registrar(id, ubicacion);
        if (secreto == null) {
            return false;
        }

        try {
            socketCentral = new Socket();
            socketCentral.connect(new InetSocketAddress(hostCentral, puertoCentral), 3000);
            socketCentral.setSoTimeout(5000);
            inCentral = new BufferedInputStream(socketCentral.getInputStream());
            outCentral = socketCentral.getOutputStream();
            Trama.iniciar(inCentral, outCentral);

            String respuesta = intercambiar("AUTH#" + id);
            if (!respuesta.startsWith("CHALLENGE#")) {
                System.out.println("CENTRAL no inició el desafío: " + respuesta);
                cerrarCentral();
                return false;
            }

            String desafio = respuesta.substring("CHALLENGE#".length());
            String prueba = Cripto.hmac(secreto, desafio);
            respuesta = intercambiar("PROOF#" + id + "#" + prueba);
            if (!respuesta.startsWith("OK#")) {
                System.out.println("Autenticación rechazada por CENTRAL: " + respuesta);
                cerrarCentral();
                return false;
            }

            String claveCifrada = respuesta.substring("OK#".length());
            byte[] claveEnvoltorio = Cripto.claveEnvoltorio(secreto, desafio);
            String claveEnBase64;
            try {
                claveEnBase64 = Cripto.descifrar(claveEnvoltorio, claveCifrada, id);
                claveSesion = Cripto.deB64(claveEnBase64);
            } catch (Exception e) {
                System.out.println("CENTRAL envió una clave de sesión no válida: " + e.getMessage());
                cerrarCentral();
                return false;
            }

            if (claveSesion.length != 32) {
                System.out.println("La clave de sesión recibida no tiene el tamaño esperado");
                cerrarCentral();
                return false;
            }

            versionClave++;
            paqueteClaveEngine = crearPaqueteClaveEngine();

            respuesta = intercambiar("REGISTER#" + id + "#" + ubicacion);
            if (!"OK".equals(respuesta)) {
                System.out.println("CENTRAL rechazó el registro de la estación: " + respuesta);
                cerrarCentral();
                return false;
            }

            averiaAvisada = false;
            conectado = true;
            revocadaPorCentral = false;
            System.out.println("Monitor autenticado y registrado en CENTRAL: " + id);
            return true;
        } catch (IOException e) {
            System.out.println("No se pudo conectar o autenticar con CENTRAL: " + e.getMessage());
            cerrarCentral();
            return false;
        }
    }

    private String crearPaqueteClaveEngine() {
        String version = Long.toString(versionClave);
        String desafio = Cripto.aB64(Cripto.aleatorios(32));
        byte[] claveEnvoltorio = Cripto.claveEnvoltorio(secreto, desafio + "#" + version);
        String claveCifrada = Cripto.cifrar(claveEnvoltorio, Cripto.aB64(claveSesion), id + "#" + version);
        return version + "#" + desafio + "#" + claveCifrada;
    }
    /*
    Envía un ping para que CENTRAL sepa que el Monitor sigue activo.
    Cuando cambia el estado de la estación, comunica la avería o recuperación.
    */
    private void mantenerCentral() throws IOException {
        String respuesta = intercambiar("PING#" + id);
        if (!"OK".equals(respuesta)) {
            throw new IOException("Respuesta inesperada al PING: " + respuesta);
        }

        if (enAveria != averiaAvisada) {
            String mensaje;
            if (enAveria) {
                mensaje = "FAULT#" + id;
            } else {
                mensaje = "RECOVER#" + id;
            }
            respuesta = intercambiar(mensaje);
            if (!"OK".equals(respuesta)) {
                throw new IOException("CENTRAL rechazó " + mensaje + ": " + respuesta);
            }
            averiaAvisada = enAveria;
            System.out.println("CENTRAL actualizado: " + mensaje);
        }
    }

    /*
    Envuelve mantenerCentral() gestionando la reconexión automática si CENTRAL
    se cae o se reinicia, permitiendo llamarlo tanto esperando al Engine como dentro del bucle de salud.
    */
    private void mantenerCentralSeguro() throws InterruptedException {
        if (reautenticarSolicitado) {
            reautenticarSolicitado = false;
            System.out.println("Menú: se registra de nuevo en WM_Registry y se autentica en CENTRAL...");
            cerrarCentral();
            reconectar(false);
            return;
        }
        try {
            mantenerCentral();
        } catch (IOException e) {
            System.out.println("Conexión con CENTRAL perdida: " + e.getMessage());
            cerrarCentral();
            // Tras una revocación la estación no vuelve sola: hay que registrarse de nuevo desde el menú (opción 1).
            // Ante un corte de red o un reinicio de CENTRAL sí reconecta automáticamente.
            reconectar(inicioManual || revocadaPorCentral);
        }
    }

    /*
    Vuelve a conectar con CENTRAL (pidiendo antes el secreto a WM_Registry). En modo manual espera
    primero a que se elija la opción 1 del menú; en modo normal reintenta cada 5 segundos.
    */
    private void reconectar(boolean esperarMenu) throws InterruptedException {
        if (esperarMenu) {
            System.out.println("Elige la opción 1 del menú para registrarte en WM_Registry y autenticarte de nuevo.");
            while (!reautenticarSolicitado) {
                Thread.sleep(300);
            }
            reautenticarSolicitado = false;
        }
        while (!conectarCentral()) {
            Thread.sleep(5000);
        }
    }

    // ---------- Menú de consola ----------

    private void mostrarMenu() {
        System.out.println("===== MENÚ DEL MONITOR " + id + " =====");
        System.out.println(" 1) Registrarse en WM_Registry y autenticarse en CENTRAL");
        System.out.println("    (credenciales por HTTPS; sirve para registrarse y para volver a autenticarse tras una revocación de claves)");
        System.out.println(" 2) Ver estado");
        System.out.println(" 3) Mostrar este menú");
    }

    private void mostrarEstado() {
        String clave = claveSesion != null ? "activa (versión " + versionClave + ")" : "sin clave";
        System.out.println("Estado de " + id + " (" + ubicacion + "): CENTRAL " + (conectado ? "conectado y autenticado" : "sin conexión")
                + " | clave de sesión: " + clave + " | estación: " + (enAveria ? "averiada o con fuga" : "OK"));
    }

    private void iniciarMenu() {
        Thread hilo = new Thread(() -> {
            mostrarMenu();
            try {
                BufferedReader teclado = new BufferedReader(new InputStreamReader(System.in));
                String linea;
                while ((linea = teclado.readLine()) != null) {
                    switch (linea.trim()) {
                        case "1" -> {
                            reautenticarSolicitado = true;
                            System.out.println("Solicitado: se registrará en WM_Registry y se autenticará en CENTRAL.");
                        }
                        case "2" -> mostrarEstado();
                        case "3", "" -> mostrarMenu();
                        default -> System.out.println("Opción no válida. Escribe 3 para ver el menú.");
                    }
                }
            } catch (IOException ignored) {
                // sin consola: el Monitor sigue funcionando sin menú
            }
        });
        hilo.setDaemon(true);
        hilo.start();
    }

    /*
    Cierra el protocolo y el socket de CENTRAL y limpia las referencias
    para que se pueda volver a conectar más adelante.
    */
    private void cerrarCentral() {
        try {
            if (outCentral != null) {
                Trama.cerrar(outCentral);
            }
            if (socketCentral != null) {
                socketCentral.close();
            }
        } catch (IOException ignored) { }
        socketCentral = null;
        inCentral = null;
        outCentral = null;
        claveSesion = null;
        paqueteClaveEngine = null;
        conectado = false;
    }

    /*
    Atiende una conexión del Engine. La primera línea identifica el protocolo;
    después pide el estado de salud aproximadamente cada segundo y comunica
    los cambios a CENTRAL.
    */
    private void atenderEngine(Socket engine) throws InterruptedException {
        boolean identificado = false;
        try (engine) {
            engine.setSoTimeout(3000);
            OutputStream out = engine.getOutputStream();
            BufferedReader in = new BufferedReader(new InputStreamReader(engine.getInputStream()));

            if (!"CONECTAR".equals(in.readLine())) {
                out.write("KO#NO_ES_ENGINE\n".getBytes());
                out.flush();
                return;
            }
            identificado = true;
            out.write(("ID#" + id + "#" + ubicacion + "#" + paqueteClaveEngine + "\n").getBytes());
            out.flush();
            System.out.println("Engine conectado a Monitor (" + id + ")");

            while (true) {
                mantenerCentralSeguro();
                out.write(("SALUD#" + id + "#" + paqueteClaveEngine + "\n").getBytes());
                out.flush();
                String respuesta = in.readLine();
                if (respuesta == null) throw new IOException("El Engine cerró la conexión");

                boolean averiaAnterior = enAveria;
                enAveria = !respuesta.startsWith("OK");
                if (averiaAnterior != enAveria) {
                    if (enAveria) {
                        System.out.println("Avería/Fuga detectada en WS (" + respuesta + ")");
                    } else {
                        System.out.println("Avería/Fuga resuelta en WS");
                    }
                }
                Thread.sleep(1000);
            }
        } catch (SocketTimeoutException e) {
            if (identificado) {
                enAveria = true;
                System.out.println("El Engine no responde (Timeout): reportando avería a CENTRAL");
                mantenerCentralSeguro();
            }
        } catch (IOException e) {
            if (identificado) {
                enAveria = true;
                System.out.println("Conexión con Engine perdida (" + e.getMessage() + "): reportando avería a CENTRAL");
                mantenerCentralSeguro();
            }
        }
    }

    /*
    Mantiene el servidor disponible para el Engine. El tiempo de espera de
    accept permite seguir enviando PING a CENTRAL mientras espera conexiones.
    Si CENTRAL se desconecta, intenta restablecer la conexión.
    */
    private void ejecutar() {
        try (ServerSocket servidor = new ServerSocket(puertoMonitor)) {
            servidor.setSoTimeout(1000);
            System.out.println("Esperando al Engine en el puerto " + puertoMonitor);
            while (true) {
                mantenerCentralSeguro();
                try {
                    atenderEngine(servidor.accept());
                } catch (SocketTimeoutException ignored) {
                    // Revisa CENTRAL y espera otra conexión del Engine.
                }
            }
        } catch (IOException e) {
            System.out.println("Error en el servidor del Engine: " + e.getMessage());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } finally {
            cerrarCentral();
        }
    }

    /*
    Los argumentos son: puerto local del Monitor, host y puerto de CENTRAL,
    ID de la estación y ubicación. La ubicación puede ocupar varios argumentos.
    */
    public static void main(String[] args) {
        if (args.length < 5) {
            System.out.println("Uso: WM_WS_M <puertoMonitor> <hostCentral> <puertoCentral> <id> <ubicacion>");
            return;
        }
        try {
            String ubicacion = String.join(" ", Arrays.copyOfRange(args, 4, args.length));
            WM_WS_M monitor = new WM_WS_M(args[3], ubicacion, Integer.parseInt(args[0]), args[1], Integer.parseInt(args[2]));
            monitor.iniciarMenu();
            if (monitor.inicioManual) {
                System.out.println("Modo manual: elige la opción 1 del menú para registrarte en WM_Registry y autenticarte en CENTRAL.");
                while (!monitor.reautenticarSolicitado) {
                    Thread.sleep(300);
                }
                monitor.reautenticarSolicitado = false;
            }
            while (!monitor.conectarCentral()) {
                Thread.sleep(5000);
            }
            monitor.reautenticarSolicitado = false;
            monitor.ejecutar();
        } catch (NumberFormatException e) {
            System.out.println("Los puertos deben ser números");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}