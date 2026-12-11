import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/*
Lector mínimo de JSON para las respuestas de la API de CENTRAL (arrays de objetos planos).
Se evita usar una librería para no añadir dependencias al proyecto.
*/
final class Json {
    private Json() { }

    // Separa un array JSON en el texto de cada objeto de primer nivel.
    static List<String> objetos(String array) {
        List<String> lista = new ArrayList<>();
        int profundidad = 0, inicio = -1;
        boolean enTexto = false, escapado = false;
        for (int i = 0; i < array.length(); i++) {
            char c = array.charAt(i);
            if (enTexto) {
                if (escapado) escapado = false;
                else if (c == '\\') escapado = true;
                else if (c == '"') enTexto = false;
                continue;
            }
            if (c == '"') enTexto = true;
            else if (c == '{') { if (profundidad++ == 0) inicio = i; }
            else if (c == '}') { if (--profundidad == 0 && inicio >= 0) { lista.add(array.substring(inicio, i + 1)); inicio = -1; } }
        }
        return lista;
    }

    // Convierte un objeto plano en clave -> valor (texto). null y los valores anidados se guardan como null.
    static Map<String, String> plano(String objeto) {
        Map<String, String> mapa = new HashMap<>();
        int i = objeto.indexOf('{') + 1;
        int n = objeto.length();
        while (i < n) {
            i = saltar(objeto, i);
            if (i >= n || objeto.charAt(i) == '}') break;
            if (objeto.charAt(i) != '"') { i++; continue; }
            int[] fin = new int[1];
            String clave = leerTexto(objeto, i, fin);
            i = saltar(objeto, fin[0]);
            if (i >= n || objeto.charAt(i) != ':') continue;
            i = saltar(objeto, i + 1);
            if (i >= n) break;
            char c = objeto.charAt(i);
            if (c == '"') {
                mapa.put(clave, leerTexto(objeto, i, fin));
                i = fin[0];
            } else if (c == '{' || c == '[') {
                i = cerrar(objeto, i);
                mapa.put(clave, null);
            } else {
                int j = i;
                while (j < n && ",}] \n\r\t".indexOf(objeto.charAt(j)) < 0) j++;
                String literal = objeto.substring(i, j);
                mapa.put(clave, literal.equals("null") ? null : literal);
                i = j;
            }
            i = saltar(objeto, i);
            if (i < n && objeto.charAt(i) == ',') i++;
        }
        return mapa;
    }

    private static int saltar(String s, int i) {
        while (i < s.length() && Character.isWhitespace(s.charAt(i))) i++;
        return i;
    }

    // Lee un texto JSON que empieza en i (comilla) y deja en fin[0] la posición siguiente a la comilla de cierre.
    private static String leerTexto(String s, int i, int[] fin) {
        StringBuilder sb = new StringBuilder();
        int j = i + 1;
        while (j < s.length()) {
            char c = s.charAt(j);
            if (c == '\\' && j + 1 < s.length()) {
                char d = s.charAt(j + 1);
                switch (d) {
                    case 'n' -> sb.append('\n');
                    case 't' -> sb.append('\t');
                    case 'r' -> sb.append('\r');
                    case 'u' -> {
                        if (j + 5 < s.length()) { sb.append((char) Integer.parseInt(s.substring(j + 2, j + 6), 16)); j += 4; }
                    }
                    default -> sb.append(d);
                }
                j += 2;
            } else if (c == '"') {
                fin[0] = j + 1;
                return sb.toString();
            } else { sb.append(c); j++; }
        }
        fin[0] = s.length();
        return sb.toString();
    }

    // Salta un valor anidado ({...} o [...]) y devuelve la posición siguiente.
    private static int cerrar(String s, int i) {
        int profundidad = 0;
        boolean enTexto = false, escapado = false;
        for (int j = i; j < s.length(); j++) {
            char c = s.charAt(j);
            if (enTexto) {
                if (escapado) escapado = false;
                else if (c == '\\') escapado = true;
                else if (c == '"') enTexto = false;
                continue;
            }
            if (c == '"') enTexto = true;
            else if (c == '{' || c == '[') profundidad++;
            else if (c == '}' || c == ']') { if (--profundidad == 0) return j + 1; }
        }
        return s.length();
    }

    static String escapar(String t) {
        if (t == null) return "";
        return t.replace("\\", "\\\\").replace("\"", "\\\"").replace("\n", " ").replace("\r", " ");
    }
}
