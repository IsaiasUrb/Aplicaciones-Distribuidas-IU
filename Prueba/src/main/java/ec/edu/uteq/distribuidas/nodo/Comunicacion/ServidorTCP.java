package ec.edu.uteq.distribuidas.nodo.Comunicacion;

import java.io.*;
import java.net.*;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Servidor TCP multihilo con pool de hilos fijo.
 * Escucha en el puerto 9000 y atiende comandos:
 * HORA  -> retorna la hora actual del servidor
 * ECO   -> retorna el mensaje prefijado con ECO:
 * SALIR -> cierra la conexión del cliente
 */
public class ServidorTCP {

    private static final int PUERTO = 9008;
    private static final int MAX_HILOS = 10;

    private static final AtomicInteger contadorClientes =
            new AtomicInteger(0);

    public static void main(String[] args) {

        ExecutorService pool =
                Executors.newFixedThreadPool(MAX_HILOS);

        try (ServerSocket servidor =
                     new ServerSocket(PUERTO)) {

            System.out.println("[" + timestamp()
                    + "] Servidor listo en: "
                    + PUERTO);

            while (true) {

                Socket cliente = servidor.accept();

                // BLOQUEA hasta nueva conexión

                int id =
                        contadorClientes.incrementAndGet();

                System.out.println("[" + timestamp()
                        + "] Cliente #"
                        + id
                        + " conectado desde "
                        + cliente.getInetAddress());

                pool.submit(
                        new ManejadorCliente(cliente, id)
                );
            }

        } catch (IOException e) {

            System.err.println(
                    "Error en servidor: "
                            + e.getMessage()
            );
        }
    }

    public static String timestamp() {

        return LocalDateTime.now()
                .format(
                        DateTimeFormatter.ofPattern(
                                "HH:mm:ss.SSS"
                        )
                );
    }

    // Clase interna para manejar clientes
    static class ManejadorCliente implements Runnable {

        private final Socket socket;
        private final int idCliente;

        ManejadorCliente(Socket socket,
                         int idCliente) {

            this.socket = socket;
            this.idCliente = idCliente;
        }

        @Override
        public void run() {

            try (
                    BufferedReader entrada =
                            new BufferedReader(
                                    new InputStreamReader(
                                            socket.getInputStream()
                                    )
                            );

                    PrintWriter salida =
                            new PrintWriter(
                                    socket.getOutputStream(),
                                    true
                            )
            ) {

                String linea;

                while ((linea = entrada.readLine())
                        != null) {

                    System.out.println(
                            "[" + ServidorTCP.timestamp()
                                    + "] Cliente#"
                                    + idCliente
                                    + " > "
                                    + linea
                    );

                    if (linea.equalsIgnoreCase(
                            "HORA")) {

                        salida.println(
                                "HORA_ACTUAL: "
                                        + ServidorTCP.timestamp()
                        );

                    } else if (
                            linea.toUpperCase()
                                    .startsWith("ECO")
                    ) {

                        String mensaje =
                                linea.length() > 4
                                        ? linea.substring(4)
                                        : "(vacío)";

                        salida.println(
                                "ECO [#"
                                        + idCliente
                                        + "]: "
                                        + mensaje
                        );

                    } else if (
                            linea.equalsIgnoreCase(
                                    "SALIR")
                    ) {

                        salida.println(
                                "ADIOS: hasta luego cliente #"
                                        + idCliente
                        );

                        System.out.println(
                                "[" + ServidorTCP.timestamp()
                                        + "] Cliente #"
                                        + idCliente
                                        + " desconectado."
                        );

                        break;

                    } else {

                        salida.println(
                                "ERROR: comando desconocido -> "
                                        + linea
                        );
                    }
                }

            } catch (IOException e) {

                System.err.println(
                        "Error cliente #"
                                + idCliente
                                + ": "
                                + e.getMessage()
                );
            }
        }
    }
}