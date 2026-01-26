🖨️ Kafka Print System - Gestión Avanzada de Impresión Distribuida

Este proyecto implementa un sistema distribuido robusto para la gestión de colas de impresión corporativas. Utilizando Apache Kafka en modo KRaft (sin Zookeeper), el sistema desacopla la recepción de documentos de su procesamiento físico, permitiendo escalabilidad horizontal, persistencia de datos y transformación en tiempo real.

🏗️ 1. Arquitectura del Sistema
El diseño sigue una arquitectura orientada a eventos (EDA) con los siguientes patrones:

Productor-Consumidor: Desacople entre empleados e impresoras.

Publicador-Suscriptor (Pub/Sub): Para realizar archivado y transformación en paralelo.

Enrutamiento por Contenido: El servicio transformador decide el destino según el tipo de impresión.

Particionado: Paralelismo real en la impresión (2 canales para color, 3 para B/N).

Diagrama de Flujo de Datos
Fragmento de código

graph TD
    User((Empleado)) -->|JSON| TopicEntrada[Topic: solicitudes-impresion]
    
    TopicEntrada -->|Group: archivado| Archivador[📦 Servicio Archivador]
    TopicEntrada -->|Group: transformacion| Transformador[⚙️ Servicio Transformador]
    
    Archivador --> Disk[(Backup en Disco)]
    
    Transformador -->|Lógica de Paginación| Router{¿Color o B/N?}
    
    Router -->|Color| TColor[Topic: cola-impresion-color]
    Router -->|B/N| TBN[Topic: cola-impresion-bn]
    
    subgraph Impresoras Color [2 Particiones]
    TColor --> PColor1[🖨️ Impresora Color 1]
    TColor --> PColor2[🖨️ Impresora Color 2]
    end
    
    subgraph Impresoras BN [3 Particiones]
    TBN --> PBN1[🖨️ Impresora B/N 1]
    TBN --> PBN2[🖨️ Impresora B/N 2]
    TBN --> PBN3[🖨️ Impresora B/N 3]
    end
Estructura del Mensaje (JSON)
El sistema espera mensajes con este formato:

JSON

{
  "titulo": "Informe_Anual",
  "documento": "Texto extenso que será paginado automáticamente...",
  "tipo": "Color",
  "sender": "Miguel Goyena"
}
🚀 2. Guía de Instalación (Desde Cero)
Requisitos Previos
Java JDK 17 o superior.

Apache Kafka 4.1.1 (Binarios).

Maven (para compilar el proyecto).

PASO 1: Despliegue de Kafka (Infraestructura)
Sigue estos comandos en PowerShell desde la carpeta de instalación de Kafka (ej: C:\kafka).

Formatear el almacenamiento (Solo la primera vez):

PowerShell

# Genera un ID y cópialo
.\bin\windows\kafka-storage.bat random-uuid

# Formatea usando ese ID (Sustituye <UUID>)
.\bin\windows\kafka-storage.bat format -t <UUID> -c .\config\kraft\server.properties
Arrancar el servidor:

PowerShell

.\bin\windows\kafka-server-start.bat .\config\kraft\server.properties
(Mantener esta ventana abierta).

Crear los Topics (Infraestructura): Abre una nueva terminal y ejecuta el script de aprovisionamiento:

PowerShell

# Topic Entrada (1 partición)
.\bin\windows\kafka-topics.bat --create --topic solicitudes-impresion --bootstrap-server localhost:9092

# Topic Color (2 particiones -> 2 Impresoras)
.\bin\windows\kafka-topics.bat --create --topic cola-impresion-color --partitions 2 --bootstrap-server localhost:9092

# Topic B/N (3 particiones -> 3 Impresoras)
.\bin\windows\kafka-topics.bat --create --topic cola-impresion-bn --partitions 3 --bootstrap-server localhost:9092
PASO 2: Ejecución del Software (Java)
El orden de arranque es importante para ver el flujo completo. Ejecuta las siguientes clases desde tu IDE (Eclipse/IntelliJ) o terminal:

ServicioTransformador: El cerebro del sistema. Se quedará esperando mensajes.

ServicioArchivador: Creará carpetas en C:/impresiones_backup/.

ImpresoraColor: Simula el hardware de impresión a color.

ImpresoraBN: Simula el hardware monocromo.

EmpleadoProducer: ¡Arranca esto al final! Es la interfaz de usuario interactiva.

🎮 3. Manual de Usuario (Pruebas)

El sistema incluye un Productor Interactivo. Al iniciar EmpleadoProducer, sigue las instrucciones en consola:

Envío de Trabajos:

Introduce tu nombre (Sender).

Selecciona tipo (Color o BN).

Escribe el contenido.

Resultado: Verás cómo el mensaje viaja por el Transformador y llega a la impresora correspondiente.

Prueba de Resiliencia:

Prueba a cerrar las impresoras y enviar mensajes.

Al volver a abrirlas, se imprimirán automáticamente (Persistencia de Kafka).

Apagado Remoto (Poison Pill):

Cuando el programa pregunte ¿Enviar otro documento? (s/n), escribe n.

El sistema enviará una señal de SHUTDOWN que apagará automáticamente todos los servicios conectados (Impresoras, Transformador y Archivador) de forma segura.

🛠️ 4. Mantenimiento y Operaciones

Limpieza Total (Reset de Fábrica)
Si necesitas reiniciar el entorno completamente:

Detén el servidor Kafka (Ctrl + C).

Borra la carpeta de logs temporales (normalmente C:\tmp\kafka-logs).

Vuelve a ejecutar los pasos de "Formatear almacenamiento" y "Crear Topics".

Comandos de Diagnóstico
Si algo no funciona, usa estos comandos para ver qué pasa dentro de las tuberías:

PowerShell

# Ver mensajes en cola Color en tiempo real
.\bin\windows\kafka-console-consumer.bat --topic cola-impresion-color --from-beginning --bootstrap-server localhost:9092

# Listar todos los topics activos
.\bin\windows\kafka-topics.bat --list --bootstrap-server localhost:9092
