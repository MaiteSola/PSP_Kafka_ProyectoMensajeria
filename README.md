# 🖨️ Kafka Servicio de Mensajería - Gestión de Impresión Distribuida

![Java](https://img.shields.io/badge/Java-17%2B-ED8B00?style=for-the-badge&logo=openjdk&logoColor=white)
![Apache Kafka](https://img.shields.io/badge/Apache_Kafka-231F20?style=for-the-badge&logo=apachekafka&logoColor=white)
![Architecture](https://img.shields.io/badge/Architecture-EDA-blue?style=for-the-badge)

Este proyecto implementa un sistema distribuido de alto rendimiento para la gestión de colas de impresión corporativas. Basado en una **Arquitectura Orientada a Eventos (EDA)** sobre Apache Kafka (modo KRaft), el sistema garantiza el desacoplamiento total entre productores y consumidores, asegurando escalabilidad horizontal, persistencia y tolerancia a fallos.

---

## 🏗️ 1. Arquitectura del Sistema

El diseño cumple estrictamente con los requisitos de procesamiento paralelo y separación de responsabilidades:

### Patrones de Diseño Implementados
* **Productor-Consumidor:** Desacople asíncrono entre la solicitud (Empleado) y la ejecución (Impresora).
* **Publicador-Suscriptor (Pub/Sub):** El `TopicEntrada` es consumido simultáneamente por el *Archivador* y el *Transformador* sin competencia (Consumer Groups distintos).
* **Enrutamiento por Contenido (Content-Based Routing):** El servicio transformador analiza el payload y decide el destino (`Color` vs `B/N`).
* **Particionado Estratégico:**
    * **Color:** 2 Particiones (Concurrencia para 2 impresoras).
    * **B/N:** 3 Particiones (Concurrencia para 3 impresoras).

### Diagrama de Flujo de Datos
```mermaid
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
```

### Modelo de Datos (JSON)
El payload estándar del sistema es:

JSON
{
  "titulo": "Informe_Trimestral",
  "documento": "Texto extenso que será paginado automáticamente por el transformador...",
  "tipo": "Color",
  "sender": "Miguel Goyena"
}


## 🚀 2. Guía de Instalación y Despliegue

### 📋 Requisitos Previos
* **Java JDK 17** o superior.
* **Apache Kafka 4.1.1** (Binarios).
* **Maven** (Gestión de dependencias).

### ⚙️ PASO 1: Inicialización de Infraestructura (Kafka)
Ejecutar los siguientes comandos en una terminal **PowerShell** desde la carpeta raíz de Kafka:

**1. Formatear Almacenamiento (Cluster ID)**
```powershell
$UUID = .\bin\windows\kafka-storage.bat random-uuid
.\bin\windows\kafka-storage.bat format -t $UUID -c .\config\kraft\server.properties

```

## Arrancar Servidor:

```PowerShell
.\bin\windows\kafka-server-start.bat .\config\kraft\server.properties
```

## Aprovisionamiento de Topics:


# Entrada (1 partición)
```PowerShell
.\bin\windows\kafka-topics.bat --create --topic solicitudes-impresion --bootstrap-server localhost:9092
```
# Color (2 particiones para balanceo de carga)
```PowerShell
.\bin\windows\kafka-topics.bat --create --topic cola-impresion-color --partitions 2 --bootstrap-server localhost:9092
```
# B/N (3 particiones para balanceo de carga)
```PowerShell
.\bin\windows\kafka-topics.bat --create --topic cola-impresion-bn --partitions 3 --bootstrap-server localhost:9092
```
### PASO 2: Ejecución de Servicios (Java)
Para validar el flujo completo, inicie los componentes en el siguiente orden:

**ServicioTransformador:** Núcleo del sistema (Router & Paginador).

**ServicioArchivador:** Sistema de auditoría/backup.

**ImpresoraColor:** Simulación de hardware color.

**ImpresoraBN:** Simulación de hardware monocromo.

**EmpleadoProducer:** Interfaz CLI para envío de trabajos.

### 🎮 3. Manual de Usuario y Pruebas
El sistema cuenta con una CLI interactiva (EmpleadoProducer) para pruebas funcionales:

**Caso de Uso 1:** Flujo Normal
   Iniciar EmpleadoProducer.

   Introducir Sender y seleccionar Tipo (Color o BN).

   ***Resultado esperado:*** El mensaje es procesado por el transformador y aparece únicamente en la consola de la impresora correspondiente.

**Caso de Uso 2:** Persistencia y Tolerancia a Fallos
   Detener las aplicaciones ImpresoraColor e ImpresoraBN.

   Enviar varios trabajos desde el Productor.

   Reiniciar las impresoras.

   ***Resultado esperado:*** Las impresoras reciben y procesan automáticamente los trabajos acumulados (Offset management).

**Caso de Uso 3:** Poison Pill (Apagado Remoto)
   En el prompt ¿Enviar otro documento? (s/n), seleccionar n.

   ***Resultado:*** El sistema emite un evento SHUTDOWN con privilegios de administrador que detiene graciosamente todos los microservicios conectados.

### 🛠️ 4. Mantenimiento y Diagnóstico
Comandos de Monitorización (Spying)
Utilice estos comandos para inspeccionar el tráfico en tiempo real en ambas colas:

Monitorizar Cola COLOR:

```PowerShell
.\bin\windows\kafka-console-consumer.bat --topic cola-impresion-color --from-beginning --bootstrap-server localhost:9092
```
Monitorizar Cola B/N:

```PowerShell
.\bin\windows\kafka-console-consumer.bat --topic cola-impresion-bn --from-beginning --bootstrap-server localhost:9092
```
Verificar Estado de Consumidores (Lag): Comando útil para ver si las impresoras tienen trabajo acumulado pendiente.

```PowerShell
.\bin\windows\kafka-consumer-groups.bat --bootstrap-server localhost:9092 --describe --all-groups
```
Limpieza del Entorno
Para restablecer el sistema al estado inicial (borrado de datos):

Detener Kafka.

Eliminar carpeta de logs (ej: C:\tmp\kafka-logs).

Reformatear almacenamiento (ver Paso 1).

Desarrollado por: Maite Sola Asignatura: Programación de Servicios y Procesos (PSP)
