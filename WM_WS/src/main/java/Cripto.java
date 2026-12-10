import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.util.Base64;
import javax.crypto.Cipher;
import javax.crypto.Mac;
import javax.crypto.spec.GCMParameterSpec;
import javax.crypto.spec.SecretKeySpec;

/*
Funciones criptográficas de WaterManagement. Es la misma clase en CENTRAL y en las WS.
- AES-256-GCM para cifrar mensajes (confidencialidad + integridad).
- HMAC-SHA256 para demostrar que se conoce el secreto sin enviarlo nunca.
*/
public class Cripto {
    private static final SecureRandom RND = new SecureRandom();
    private static final int NONCE = 12;      // bytes del nonce de GCM
    private static final int TAG_BITS = 128;  // tamaño de la etiqueta de autenticación

    // ---- utilidades ----
    static byte[] aleatorios(int n) { byte[] b = new byte[n]; RND.nextBytes(b); return b; }
    static String aleatoriosB64(int n) { return aB64(aleatorios(n)); }
    static String aB64(byte[] b) { return Base64.getEncoder().encodeToString(b); }
    static byte[] deB64(String s) { return Base64.getDecoder().decode(s); }

    // Comparación en tiempo constante (no revela en qué posición falla)
    static boolean iguales(String a, String b) {
        return MessageDigest.isEqual(a.getBytes(StandardCharsets.UTF_8), b.getBytes(StandardCharsets.UTF_8));
    }

    // ---- AES-GCM ----
    // Devuelve Base64( nonce(12) + texto cifrado + etiqueta(16) ). El nonce es nuevo en cada mensaje.
    // 'aad' son datos asociados (por ejemplo el id de la estación): no van cifrados pero sí autenticados.
    static String cifrar(byte[] clave, String texto, String aad) {
        try {
            byte[] nonce = aleatorios(NONCE);
            Cipher c = Cipher.getInstance("AES/GCM/NoPadding");
            c.init(Cipher.ENCRYPT_MODE, new SecretKeySpec(clave, "AES"), new GCMParameterSpec(TAG_BITS, nonce));
            c.updateAAD(aad.getBytes(StandardCharsets.UTF_8));
            byte[] ct = c.doFinal(texto.getBytes(StandardCharsets.UTF_8));
            byte[] todo = new byte[NONCE + ct.length];
            System.arraycopy(nonce, 0, todo, 0, NONCE);
            System.arraycopy(ct, 0, todo, NONCE, ct.length);
            return aB64(todo);
        } catch (Exception e) {
            throw new IllegalStateException("No se pudo cifrar: " + e.getMessage(), e);
        }
    }

    // Lanza SecurityException si el mensaje fue alterado, la clave no es la correcta o el aad no coincide.
    static String descifrar(byte[] clave, String base64, String aad) {
        try {
            byte[] todo = deB64(base64);
            if (todo.length < NONCE + TAG_BITS / 8) throw new SecurityException("mensaje demasiado corto");
            Cipher c = Cipher.getInstance("AES/GCM/NoPadding");
            c.init(Cipher.DECRYPT_MODE, new SecretKeySpec(clave, "AES"), new GCMParameterSpec(TAG_BITS, todo, 0, NONCE));
            c.updateAAD(aad.getBytes(StandardCharsets.UTF_8));
            return new String(c.doFinal(todo, NONCE, todo.length - NONCE), StandardCharsets.UTF_8);
        } catch (SecurityException e) {
            throw e;
        } catch (Exception e) {
            throw new SecurityException("mensaje alterado o clave incorrecta");
        }
    }


    // Prueba de que se conoce el secreto: HMAC-SHA256(secreto, desafío). El secreto no viaja.
    static String hmac(String secretoB64, String desafioB64) {
        try {
            Mac m = Mac.getInstance("HmacSHA256");
            m.init(new SecretKeySpec(deB64(secretoB64), "HmacSHA256"));
            return aB64(m.doFinal(desafioB64.getBytes(StandardCharsets.UTF_8)));
        } catch (Exception e) {
            throw new IllegalStateException("No se pudo calcular el HMAC: " + e.getMessage(), e);
        }
    }

    // Clave de un solo uso (SHA-256 de secreto + desafío) para enviar la clave de sesión cifrada.
    static byte[] claveEnvoltorio(String secretoB64, String desafioB64) {
        try {
            MessageDigest sha = MessageDigest.getInstance("SHA-256");
            sha.update(deB64(secretoB64));
            sha.update(desafioB64.getBytes(StandardCharsets.UTF_8));
            return sha.digest();
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    // Prueba rápida:  java Cripto.java        |   java Cripto.java secreto  (genera un secreto nuevo)
    public static void main(String[] args) {
        if (args.length > 0 && args[0].equals("secreto")) { System.out.println(aleatoriosB64(32)); return; }
        byte[] k = aleatorios(32);
        String c = cifrar(k, "WS-01#START#FO-01#30", "WS-01");
        System.out.println("cifrado : " + c);
        System.out.println("descifra: " + descifrar(k, c, "WS-01"));
        try { descifrar(k, c, "WS-02"); System.out.println("FALLO: aceptó otro id"); }
        catch (SecurityException e) { System.out.println("otro id  : rechazado (" + e.getMessage() + ")"); }
    }
}