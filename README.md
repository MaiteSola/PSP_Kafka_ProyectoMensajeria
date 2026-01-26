🖨️ Kafka Print System - Gestión Avanzada de Impresión
Este proyecto implementa un sistema distribuido para la gestión de colas de impresión corporativas utilizando Apache Kafka. El sistema permite el procesamiento paralelo de documentos, su transformación automática y el archivado de seguridad.

🏗️ 1. Arquitectura del Sistema (Perfil Desarrollador)
El sistema se basa en un desacoplamiento total entre los empleados que solicitan impresiones y las impresoras físicas, permitiendo alta disponibilidad y escalabilidad.

Flujo de Datos y Topics
Entrada (solicitudes-impresion): El empleado envía un JSON. Dos grupos de consumidores distintos leen este mensaje simultáneamente:

Servicio Archivador: Guarda el JSON original en carpetas organizadas por sender.

Servicio Transformador: Divide el texto en bloques de 400 caracteres y lo redirige a la cola correspondiente.

Filtrado por Tipo: Los mensajes transformados se enrutan según el campo tipo:

cola-impresion-color (2 Particiones para 2 impresoras).

cola-impresion-bn (3 Particiones para 3 impresoras).

Modelo de Datos (JSON)
JSON

{
  "titulo": "Informe_Final",
  "documento": "Texto extenso...",
  "tipo": "Color",
  "sender": "Miguel Goyena"
}
🚀 2. Guía de Puesta en Marcha (Perfil Implantador)
Siga estos pasos para desplegar el entorno en un servidor local Windows.

Requisitos
Java 17+

Apache Kafka 4.1.1 (Configurado en modo KRaft).

Paso 1: Inicialización del Servidor
Desde la raíz de Kafka:

PowerShell

# 1. Generar ID único
$UUID = .\bin\windows\kafka-storage.bat random-uuid

# 2. Formatear almacenamiento
.\bin\windows\kafka-storage.bat format -t $UUID -c .\config\kraft\server.properties

# 3. Arrancar servidor
.\bin\windows\kafka-server-start.bat .\config\kraft\server.properties
Paso 2: Creación de la Infraestructura de Topics
Ejecute estos comandos para configurar las particiones obligatorias por diseño:

PowerShell

# Topic de Entrada General
.\bin\windows\kafka-topics.bat --create --topic solicitudes-impresion --bootstrap-server localhost:9092

# Topic Color (Optimizado para 2 impresoras)
.\bin\windows\kafka-topics.bat --create --topic cola-impresion-color --partitions 2 --bootstrap-server localhost:9092

# Topic B/N (Optimizado para 3 impresoras)
.\bin\windows\kafka-topics.bat --create --topic cola-impresion-bn --partitions 3 --bootstrap-server localhost:9092
🛠️ 3. Mantenimiento y Operaciones (Perfil Mantenedor)
Reinicio y Limpieza del Sistema
Si el sistema presenta inconsistencias o se desea realizar una limpieza total para pruebas:

Detener el servidor: Ctrl + C en la terminal de Kafka.

Limpiar datos: Eliminar la carpeta temporal de logs definida en server.properties (por defecto suele estar en /tmp/kafka-logs o la ruta configurada en log.dirs).

Borrado selectivo de Topics:

PowerShell

.\bin\windows\kafka-topics.bat --delete --topic solicitudes-impresion --bootstrap-server localhost:9092
Monitorización
Para verificar que los mensajes están fluyendo correctamente por las colas:

PowerShell

.\bin\windows\kafka-console-consumer.bat --topic cola-impresion-color --from-beginning --bootstrap-server localhost:9092
📝 Notas sobre la Implementación (DAM)
Paralelismo: El "Archivador" y el "Transformador" deben tener group.id distintos para que Kafka les entregue una copia del mismo mensaje a ambos.

Escalabilidad: Las particiones en los topics de color (2) y B/N (3) permiten que cada impresora (consumidor) lea de su propia partición, evitando colisiones y maximizando la velocidad de "impresión".
