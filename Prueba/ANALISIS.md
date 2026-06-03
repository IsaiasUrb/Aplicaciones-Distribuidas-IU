# ANALISIS.md — Examen Práctico Unidad 1
## RegistroDistribuido — Proceso de implementación

**Asignatura:** Aplicaciones Distribuidas (ISR-701)  
**Estudiante:**Isaias Abraham Urbina Romero

**Unidad:** 1 — Generalidades de los Sistemas Distribuidos  
**Universidad:** Universidad Técnica Estatal de Quevedo  
**Período:** Regular 2025-2026 SPA

---

## Estado real del proyecto

Por limitación de tiempo durante el examen, se logró implementar completamente las siguientes partes:

| Parte | Descripción                         | Estado              |
|-------|-------------------------------------|---------------------|
| A     | Comunicación TCP cliente–nodo       | ✅ Implementado      |
| B     | Relojes lógicos de Lamport          | ✅ Implementado      |
| C     | Tolerancia a fallos (heartbeat)     | ❌ No implementado   |
| D     | Elección de coordinador (Bully)     | ❌ No implementado   |
| E     | Seguridad (autenticación por token) | ❌ No implementado   |

Las clases correspondientes a las partes C, D y E existen en el proyecto pero están vacías. Se documentan a continuación los procesos y códigos de lo que sí se implementó, y se explica el diseño pensado para las partes pendientes.

---

## Configuración del proyecto — pom.xml

El proyecto usa Maven como gestor de dependencias. El artefacto se llama `RegistroDistribuido` bajo el grupo `ec.edu.uteq.distribuidas`.

```xml
<project xmlns="http://maven.apache.org/POM/4.0.0"
         xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
         xsi:schemaLocation="http://maven.apache.org/POM/4.0.0
         http://maven.apache.org/xsd/maven-4.0.0.xsd">
  <modelVersion>4.0.0</modelVersion>

  <groupId>ec.edu.uteq.distribuidas</groupId>
  <artifactId>RegistroDistribuido</artifactId>
  <version>1.0-SNAPSHOT</version>
  <packaging>jar</packaging>

  <name>RegistroDistribuido</name>
  <url>http://maven.apache.org</url>

  <properties>
    <project.build.sourceEncoding>UTF-8</project.build.sourceEncoding>
  </properties>

  <dependencies>
    <dependency>
      <groupId>junit</groupId>
      <artifactId>junit</artifactId>
      <version>3.8.1</version>
      <scope>test</scope>
    </dependency>
  </dependencies>
</project>
```

---

## Parte A — Comunicación entre procesos (TCP) ✅

### Proceso realizado

Se implementó la comunicación cliente–nodo mediante sockets TCP. El servidor es multihilo: usa un `ExecutorService` con pool fijo de 10 hilos para atender múltiples clientes concurrentemente. La delimitación de mensajes se hace por líneas de texto (`println` / `readLine`), usando `\n` como separador, lo que evita que dos mensajes enviados seguidos se solapen o trunquen en el receptor.

El servidor procesa tres comandos: `HORA`, `ECO <texto>` y `SALIR`.

### Código — ServidorTCP.java

```java
package ec.edu.uteq.distribuidas.nodo.Comunicacion;

import java.io.*;
import java.net.*;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Servidor TCP multihilo con pool de hilos fijo.
 * Escucha en el puerto 9008 y atiende comandos:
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

    static class ManejadorCliente implements Runnable {

        private final Socket socket;
        private final int idCliente;

        ManejadorCliente(Socket socket, int idCliente) {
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

                while ((linea = entrada.readLine()) != null) {

                    System.out.println(
                            "[" + ServidorTCP.timestamp()
                                    + "] Cliente#"
                                    + idCliente
                                    + " > "
                                    + linea
                    );

                    if (linea.equalsIgnoreCase("HORA")) {

                        salida.println(
                                "HORA_ACTUAL: "
                                        + ServidorTCP.timestamp()
                        );

                    } else if (linea.toUpperCase().startsWith("ECO")) {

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

                    } else if (linea.equalsIgnoreCase("SALIR")) {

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
```

### Código — ClienteTCP.java

```java
package ec.edu.uteq.distribuidas.nodo.Comunicacion;

import java.io.*;
import java.net.*;
import java.util.Scanner;

/**
 * Cliente TCP interactivo.
 * Envía comandos al servidor y muestra la respuesta.
 */
public class ClienteTCP {

    private static final String HOST = "localhost";
    private static final int PUERTO = 9008;

    public static void main(String[] args)
            throws IOException {

        try (
                Socket socket =
                        new Socket(HOST, PUERTO);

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
                        );

                Scanner teclado =
                        new Scanner(System.in)
        ) {

            System.out.println(
                    "Conectado a " + HOST + ":" + PUERTO
            );

            System.out.println("Comandos disponibles:");
            System.out.println("HORA | ECO <texto> | SALIR");
            System.out.println("-----------------------------------");

            String comando;

            while (true) {

                System.out.print("> ");

                comando = teclado.nextLine().trim();

                if (comando.isEmpty()) {
                    continue;
                }

                salida.println(comando);

                String respuesta = entrada.readLine();

                System.out.println("Servidor: " + respuesta);

                if (comando.equalsIgnoreCase("SALIR")) {
                    break;
                }
            }
        }

        System.out.println("Conexión cerrada.");
    }
}
```

### Clases pendientes de esta parte

`Mensajes.java` y `Operacion.java` quedaron vacías. La intención era que `Mensajes` encapsulara el protocolo de framing y `Operacion` modelara los datos de cada registro (id, descripción, timestamp).

---

## Parte B — Relojes lógicos de Lamport ✅

### Proceso realizado

Se implementó el reloj lógico de Lamport en la clase `Lamport`. Todos los métodos son `synchronized` para garantizar que múltiples hilos del servidor accedan al reloj sin condiciones de carrera.

- **`tick()`** — Evento local: incrementa el contador y retorna el nuevo valor. Se debía llamar antes de enviar un mensaje o al registrar una operación.
- **`update(int recibido)`** — Evento de recepción: aplica `max(local, recibido) + 1`, garantizando que la recepción sea causalmente posterior al envío.
- **`getTiempo()`** — Consulta sin modificar.

La integración de este reloj con `ServidorTCP` no llegó a completarse por falta de tiempo; la clase existe y compila correctamente pero no se instancia desde el servidor.

### Código — Lamport.java

```java
package ec.edu.uteq.distribuidas.nodo.Relojes;

public class Lamport {

    private int tiempo = 0;

    /**
     * Evento local: incrementa el reloj.
     */
    public synchronized int tick() {
        return ++tiempo;
    }

    /**
     * Evento de recepción: max(local, recibido) + 1.
     */
    public synchronized int update(int recibido) {
        tiempo = Math.max(tiempo, recibido) + 1;
        return tiempo;
    }

    /**
     * Consulta el valor actual sin modificarlo.
     */
    public synchronized int getTiempo() {
        return tiempo;
    }
}
```

---

## Partes C, D y E — No implementadas

Las clases `NodoApp.java`, `BullyAlgorit.java` y `registroEventLog.java` existen en el proyecto pero están vacías. No se alcanzó a implementar el heartbeat, la elección de coordinador ni la autenticación por token. Se reconoce que estas partes son funcionales para el cumplimiento completo del examen.

---

## Preguntas de análisis

### 1. Teorema CAP

La implementación actual (solo `ServidorTCP`) privilegia la **Disponibilidad (A)** sobre la **Consistencia (C)**, ubicándose en la categoría **AP**. El servidor sigue atendiendo clientes aunque no haya coordinación con otros nodos, lo que puede producir estados divergentes entre réplicas. No se implementó quórum ni bloqueo por consenso, así que ante una partición de red, cada nodo operaría de forma independiente sin garantizar que todos vean el mismo estado.

### 2. Falacias de la computación distribuida

**"La red es confiable":** Al usar `readLine()`, una desconexión abrupta a mitad de un mensaje genera una `IOException`. Por eso el `ManejadorCliente` la captura y la aísla al hilo del cliente sin tumbar el servidor completo.

**"La latencia es cero":** Si se hubiera implementado el heartbeat, el timeout debía calibrarse cuidadosamente: demasiado corto genera falsos positivos (marcar caído un nodo lento), demasiado largo retrasa la detección real de una falla.

**"La red es segura":** Los tokens de autenticación viajarían en texto plano sobre TCP sin TLS. En el prototipo se asume red de laboratorio; en producción se requeriría cifrado.

### 3. Tipos de transparencia

| Tipo            | ¿Se ofrece?  | Justificación                                                                             |
|-----------------|--------------|-------------------------------------------------------------------------------------------|
| **Acceso**      | ✅ Parcial   | El cliente usa el mismo protocolo y comandos sin conocer el estado interno del nodo.      |
| **Ubicación**   | ❌ No        | La IP y puerto están hardcodeados en `ClienteTCP.java`; no hay descubrimiento de nodos.  |
| **Fallos**      | ❌ No        | Si cae el nodo al que el cliente apunta, recibe `Connection refused` sin redirección.    |
| **Replicación** | ❌ No        | El cliente sabe exactamente a qué nodo se conecta; los tres nodos no actúan como uno.   |

### 4. SLA propuesto

**SLA: 99.5% de disponibilidad**

| Métrica                              | Valor           |
|--------------------------------------|-----------------|
| Inactividad permitida                | 0.5%            |
| Minutos al año (365 × 24 × 60)      | 525,600 min     |
| Inactividad anual máxima             | **2,628 min**   |
| Equivalente                          | **≈ 43.8 h/año** |
| Por mes                              | ≈ 3.65 horas    |

Con dos nodos activos (uno caído) el sistema seguiría operando. El tiempo de detección del fallo más reelección de coordinador suma aproximadamente 15 segundos por incidente, lo que es compatible con este SLA.

### 5. Bully vs Raft

**Ventajas de Raft:**
- Garantiza consistencia fuerte: las operaciones solo se confirman una vez que la mayoría las ha registrado.
- Elimina el split-brain: nunca puede haber dos líderes activos al mismo tiempo.
- Incluye replicación de log integrada; con Bully habría que implementarla aparte.

**Costos de Raft:**
- Mucho más complejo de implementar correctamente: requiere términos, votos, AppendEntries y recuperación de log divergente.
- Mayor latencia por operación: cada escritura espera quórum (2/3 nodos).
- Ventana de no disponibilidad durante elecciones (150–300 ms típicamente).

Para un prototipo académico Bully es suficiente para demostrar la elección de líder. Raft sería la opción correcta en un sistema productivo donde la consistencia importa.

