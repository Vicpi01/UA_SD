import java.io.IOException;

// Servicio de consulta del clima.
interface ProveedorClima {
    Clima consultar(String ciudad) throws IOException;
}
