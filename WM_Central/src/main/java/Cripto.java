import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.util.Arrays;
import java.util.Base64;
import javax.crypto.Cipher;
import javax.crypto.Mac;
import javax.crypto.spec.GCMParameterSpec;
import javax.crypto.spec.SecretKeySpec;

/*
Utilidades de seguridad compartidas por CENTRAL, el Monitor y el Engine.
- AES-256-GCM para cifrar cada mensaje: cifra y, además, detecta si alguien lo ha modificado.
- HMAC-SHA256 para la prueba de identidad (el secreto nunca viaja por el socket).
Formato de un mensaje cifrado: Base64( nonce de 12 bytes + texto cifrado + etiqueta de 16 bytes ).
*/
public class Cripto {
    private static final SecureRandom AZAR = new SecureRandom();
    private static final int NONCE_BYTES = 12;      // tamaño recomendado para GCM
    private static final int ETIQUETA_BITS = 128;   // etiqueta de autenticación de 16 bytes
    private static final Base64.Encoder B64 = Base64.getEncoder();
    private static final Base64.Decoder DEB64 = Base64.getDecoder();

    // Bytes aleatorios seguros (claves, secretos, desafíos).
    static byte[] aleatorios(int n) {
        byte[] b = new byte[n];
        AZAR.nextBytes(b);
        return b;
    }

    static String aleatoriosB64(int n) {
        return B64.encodeToString(aleatorios(n));
    }

    // Cifra con AES-GCM. El nonce es nuevo en cada mensaje: repetirlo con la misma clave rompería la seguridad.
    // 'aad' son datos asociados (por ejemplo el id de la estación): no se cifran, pero se autentican.
    static String cifrar(byte[] clave, String texto, String aad) throws GeneralSecurityException {
        byte[] nonce = aleatorios(NONCE_BYTES);
        Cipher c = Cipher.getInstance("AES/GCM/NoPadding");
        c.init(Cipher.ENCRYPT_MODE, new SecretKeySpec(clave, "AES"), new GCMParameterSpec(ETIQUETA_BITS, nonce));
        c.updateAAD(aad.getBytes(StandardCharsets.UTF_8));
        byte[] cifrado = c.doFinal(texto.getBytes(StandardCharsets.UTF_8));
        byte[] salida = new byte[nonce.length + cifrado.length];
        System.arraycopy(nonce, 0, salida, 0, nonce.length);
        System.arraycopy(cifrado, 0, salida, nonce.length, cifrado.length);
        return B64.encodeToString(salida);
    }

    // Descifra y comprueba la etiqueta. Lanza GeneralSecurityException si la clave o el aad no
    // coinciden, o si el mensaje fue alterado.
    static String descifrar(byte[] clave, String base64, String aad) throws GeneralSecurityException {
        byte[] datos;
        try {
            datos = DEB64.decode(base64);
        } catch (IllegalArgumentException e) {
            throw new GeneralSecurityException("Mensaje cifrado mal formado");
        }
        if (datos.length < NONCE_BYTES + ETIQUETA_BITS / 8) throw new GeneralSecurityException("Mensaje cifrado demasiado corto");
        byte[] nonce = Arrays.copyOfRange(datos, 0, NONCE_BYTES);
        byte[] cifrado = Arrays.copyOfRange(datos, NONCE_BYTES, datos.length);
        Cipher c = Cipher.getInstance("AES/GCM/NoPadding");
        c.init(Cipher.DECRYPT_MODE, new SecretKeySpec(clave, "AES"), new GCMParameterSpec(ETIQUETA_BITS, nonce));
        c.updateAAD(aad.getBytes(StandardCharsets.UTF_8));
        return new String(c.doFinal(cifrado), StandardCharsets.UTF_8);
    }

    // Prueba de identidad: HMAC-SHA256(secreto, desafío) en Base64.
    static String hmac(String secretoB64, String desafioB64) throws GeneralSecurityException {
        Mac mac = Mac.getInstance("HmacSHA256");
        mac.init(new SecretKeySpec(DEB64.decode(secretoB64), "HmacSHA256"));
        return B64.encodeToString(mac.doFinal(DEB64.decode(desafioB64)));
    }

    // Comparación en tiempo constante, para no dar pistas por el tiempo que tarda.
    static boolean iguales(String a, String b) {
        return MessageDigest.isEqual(a.getBytes(StandardCharsets.UTF_8), b.getBytes(StandardCharsets.UTF_8));
    }

    // Clave que protege la clave de sesión al enviarla: SHA-256(secreto + desafío).
    static byte[] claveEnvoltorio(String secretoB64, String desafioB64) throws GeneralSecurityException {
        MessageDigest sha = MessageDigest.getInstance("SHA-256");
        sha.update(DEB64.decode(secretoB64));
        sha.update(DEB64.decode(desafioB64));
        return sha.digest();
    }

    static byte[] deB64(String s) { return DEB64.decode(s); }
    static String aB64(byte[] b) { return B64.encodeToString(b); }

    // Pruebas rápidas: java Cripto
    public static void main(String[] args) throws Exception {
        byte[] clave = aleatorios(32);
        String msg = "WS-01#RIEGO#13#4.2#FO-01";

        String c1 = cifrar(clave, msg, "WS-01");
        String c2 = cifrar(clave, msg, "WS-01");
        check("ida y vuelta", descifrar(clave, c1, "WS-01").equals(msg));
        check("mismo texto, cifrado distinto (nonce aleatorio)", !c1.equals(c2));

        check("clave equivocada falla", falla(() -> descifrar(aleatorios(32), c1, "WS-01")));
        check("aad distinto falla", falla(() -> descifrar(clave, c1, "WS-02")));
        byte[] raw = deB64(c1);
        raw[raw.length - 1] ^= 1;                                  // alteramos un bit
        check("mensaje alterado falla", falla(() -> descifrar(clave, aB64(raw), "WS-01")));
        check("basura falla", falla(() -> descifrar(clave, "no-es-base64!", "WS-01")));

        // Flujo de autenticación: desafío, prueba y entrega de la clave de sesión
        String secreto = aleatoriosB64(32), desafio = aleatoriosB64(16);
        String prueba = hmac(secreto, desafio);
        check("HMAC correcto", iguales(prueba, hmac(secreto, desafio)));
        check("HMAC con otro secreto es distinto", !iguales(prueba, hmac(aleatoriosB64(32), desafio)));
        String envuelta = cifrar(claveEnvoltorio(secreto, desafio), aB64(clave), "WS-01");
        byte[] recibida = deB64(descifrar(claveEnvoltorio(secreto, desafio), envuelta, "WS-01"));
        check("la clave de sesión llega intacta", Arrays.equals(clave, recibida));
        System.out.println("Ejemplo de mensaje cifrado: " + c1);
    }

    interface Accion { void run() throws Exception; }
    static boolean falla(Accion a) { try { a.run(); return false; } catch (Exception e) { return true; } }
    static void check(String nombre, boolean ok) {
        System.out.println((ok ? "OK    " : "FALLO ") + nombre);
        if (!ok) System.exit(1);
    }
}