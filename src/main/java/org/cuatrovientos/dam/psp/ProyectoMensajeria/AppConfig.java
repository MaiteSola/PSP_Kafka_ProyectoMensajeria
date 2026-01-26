package org.cuatrovientos.dam.psp.ProyectoMensajeria;

public class AppConfig {
	// Dirección del servidor Kafka
	public static final String KAFKA_SERVER = "127.0.0.1:9092";

	// Nombres de los Topics
	public static final String TOPIC_ENTRADA = "solicitudes-impresion";
	public static final String TOPIC_COLOR = "cola-impresion-color";
	public static final String TOPIC_BN = "cola-impresion-bn";

	// IDs de Grupos de Consumidores (Para el patron Pub/Sub)
	public static final String GROUP_TRANSFORMADOR = "grupo-transformacion";
	public static final String GROUP_ARCHIVADOR = "grupo-archivado";
	public static final String GROUP_IMPRESORAS_COLOR = "impresoras-color-team";
	public static final String GROUP_IMPRESORAS_BN = "impresoras-bn-team";
}