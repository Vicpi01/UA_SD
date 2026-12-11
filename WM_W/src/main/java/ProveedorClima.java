import java.io.IOException;

// Origen de los datos meteorológicos. Se puede cambiar de servicio sin tocar el resto de WM_W.
interface ProveedorClima {
    Clima consultar(String ciudad) throws IOException;
}
