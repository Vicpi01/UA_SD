import java.io.BufferedInputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.Socket;

/*
Lado del Monitor de la autenticación con CENTRAL. Devuelve la clave de sesión AES de la estación.
Uso dentro del Monitor, justo después de Trama.iniciar(...):
    byte[] claveSesion = ClienteAuth.autenticar(inCentral, outCentral, id, secretoBase64);
*/
public class ClienteAuth {
    // CENTRAL ha revocado la clave de esta estación y ha cortado la conexión. El Monitor no debe reconectar solo:
    // tiene que mostrar "Clave revocada" y esperar a que el operario elija "Autenticarse de nuevo" en su menú.
    static class ClaveRevocada extends IOException {
        ClaveRevocada() { super("CENTRAL ha revocado la clave de esta estacion"); }
    }

    static byte[] autenticar(InputStream in, OutputStream out, String id, String secretoB64) throws IOException {
        Trama.enviar(in, out, "AUTH#" + id);
        String r = leer(in, out);
        if (!r.startsWith("CHALLENGE#")) throw new IOException("CENTRAL rechaza la autenticacion: " + r);
        String desafio = r.substring("CHALLENGE#".length());

        Trama.enviar(in, out, "PROOF#" + id + "#" + Cripto.hmac(secretoB64, desafio));
        r = leer(in, out);
        if (!r.startsWith("OK#")) throw new IOException("CENTRAL rechaza la autenticacion: " + r);

        String claveB64 = Cripto.descifrar(Cripto.claveEnvoltorio(secretoB64, desafio), r.substring(3), id);
        return Cripto.deB64(claveB64);
    }

    // Envía un mensaje cifrado a CENTRAL y devuelve su respuesta descifrada. Se usa después de autenticar().
    static String intercambiar(InputStream in, OutputStream out, byte[] clave, String id, String mensaje) throws IOException {
        Trama.enviar(in, out, Cripto.cifrar(clave, mensaje, id));
        String r = leer(in, out);
        if (r.startsWith("REVOKED#")) throw new ClaveRevocada();
        try {
            return Cripto.descifrar(clave, r, id);
        } catch (SecurityException e) {
            throw new IOException("Respuesta de CENTRAL no valida: " + e.getMessage());
        }
    }

    private static String leer(InputStream in, OutputStream out) throws IOException {
        String r = Trama.recibir(in, out);
        if (r == null) throw new EOFException("CENTRAL ha cerrado la conexion");
        return r;
    }

    // Prueba manual contra una CENTRAL en marcha:
    //   java ClienteAuth <host> <puerto> <id> <secreto>            un PING cifrado y termina
    //   java ClienteAuth <host> <puerto> <id> <secreto> bucle      un PING por segundo hasta que se corte o se revoque la clave
    public static void main(String[] a) throws Exception {
        try (Socket s = new Socket()) {
            s.connect(new InetSocketAddress(a[0], Integer.parseInt(a[1])), 3000);
            s.setSoTimeout(5000);
            InputStream in = new BufferedInputStream(s.getInputStream());
            OutputStream out = s.getOutputStream();
            Trama.iniciar(in, out);
            byte[] clave = autenticar(in, out, a[2], a[3]);
            System.out.println("Autenticado. Clave de sesion recibida (" + clave.length + " bytes)");
            boolean bucle = a.length > 4 && a[4].equals("bucle");
            do {
                try {
                    System.out.println("PING (cifrado) -> " + intercambiar(in, out, clave, a[2], "PING#" + a[2]));
                } catch (ClaveRevocada e) {
                    System.out.println("CLAVE REVOCADA por CENTRAL: hay que autenticarse de nuevo (nueva conexion)");
                    return;
                }
                if (bucle) Thread.sleep(1000);
            } while (bucle);
        }
    }
}