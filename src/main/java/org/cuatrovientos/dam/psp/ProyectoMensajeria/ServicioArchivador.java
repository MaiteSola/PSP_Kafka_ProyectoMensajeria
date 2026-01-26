package org.cuatrovientos.dam.psp.ProyectoMensajeria;

import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.common.serialization.StringDeserializer;
import com.google.gson.Gson;
import java.io.File;
import java.io.FileWriter;
import java.time.Duration;
import java.util.*;

public class ServicioArchivador {

	public static void main(String[] args) {
		System.out.println(">>> INICIANDO SERVICIO ARCHIVADOR (Backup)...");

		Properties props = new Properties();
		props.setProperty(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, AppConfig.KAFKA_SERVER);
		props.setProperty(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
		props.setProperty(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());

		// OJO: ID DIFERENTE al del Transformador.
		// Esto activa el modo "Publicador-Suscriptor": Todos reciben el mensaje
		props.setProperty(ConsumerConfig.GROUP_ID_CONFIG, AppConfig.GROUP_ARCHIVADOR);
		props.setProperty(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

		KafkaConsumer<String, String> consumidor = new KafkaConsumer<>(props);
		Gson gson = new Gson();

		try {
			consumidor.subscribe(Collections.singleton(AppConfig.TOPIC_ENTRADA));

			// Carpeta base para guardar archivos (Crea esta carpeta en tu PC o cambiala)
			String rutaBase = "C:/impresiones_backup/";
			new File(rutaBase).mkdirs(); // Asegura que exista

			while (true) {
				ConsumerRecords<String, String> registros = consumidor.poll(Duration.ofMillis(1000));
				for (ConsumerRecord<String, String> registro : registros) {
					try {
						Solicitud solicitud = gson.fromJson(registro.value(), Solicitud.class);

						// 1. Crear carpeta del Sender (Requisito del profesor)
						String carpetaSender = rutaBase + solicitud.getSender().replace(" ", "_");
						new File(carpetaSender).mkdirs();

						// 2. Nombre del archivo único (usamos el tiempo actual)
						String nombreArchivo = "doc_" + System.currentTimeMillis() + ".json";
						File fichero = new File(carpetaSender, nombreArchivo);

						// 3. Escribir en disco
						try (FileWriter writer = new FileWriter(fichero)) {
							writer.write(registro.value()); // Guardamos el JSON original tal cual
						}

						System.out.println(" [ARCHIVADO] Guardado backup de " + solicitud.getSender() + " en "
								+ fichero.getName());

					} catch (Exception e) {
						System.err.println("Error escribiendo fichero: " + e.getMessage());
					}
				}
			}
		} finally {
			consumidor.close();
		}
	}
}
