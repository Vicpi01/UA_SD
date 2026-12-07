import java.io.BufferedInputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.Socket;


public class ClienteAuth {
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

    private static String leer(InputStream in, OutputStream out) throws IOException {
        String r = Trama.recibir(in, out);
        if (r == null) throw new EOFException("CENTRAL ha cerrado la conexion");
        return r;
    }

    // Prueba manual contra una CENTRAL en marcha:   java ClienteAuth <host> <puerto> <id> <secreto>
    public static void main(String[] a) throws Exception {
        try (Socket s = new Socket()) {
            s.connect(new InetSocketAddress(a[0], Integer.parseInt(a[1])), 3000);
            s.setSoTimeout(5000);
            InputStream in = new BufferedInputStream(s.getInputStream());
            OutputStream out = s.getOutputStream();
            Trama.iniciar(in, out);
            byte[] clave = autenticar(in, out, a[2], a[3]);
            System.out.println("Autenticado. Clave de sesion recibida (" + clave.length + " bytes)");
            Trama.enviar(in, out, "PING#" + a[2]);
            System.out.println("PING -> " + Trama.recibir(in, out));
        }
    }
}