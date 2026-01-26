package org.cuatrovientos.dam.psp.ProyectoMensajeria;

import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.common.serialization.StringDeserializer;
import java.time.Duration;
import java.util.*;

public class ImpresoraBN {

	public static void main(String[] args) {

		System.out.println(">>> INICIANDO IMPRESORA B/N (Blanco y Negro)...");

		Properties props = new Properties();
		props.setProperty(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, AppConfig.KAFKA_SERVER);
		props.setProperty(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
		props.setProperty(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());

		// GROUP ID: Correcto, usa el grupo de BN
		props.setProperty(ConsumerConfig.GROUP_ID_CONFIG, AppConfig.GROUP_IMPRESORAS_BN);
		props.setProperty(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

		KafkaConsumer<String, String> consumidor = new KafkaConsumer<>(props);

		try {
			// Suscribirse SOLO al topic de BN
			consumidor.subscribe(Collections.singleton(AppConfig.TOPIC_BN));

			System.out.println("Esperando trabajos en: " + AppConfig.TOPIC_BN);

			while (true) {
				ConsumerRecords<String, String> registros = consumidor.poll(Duration.ofMillis(1000));
				for (ConsumerRecord<String, String> registro : registros) {

					// CORREGIDO: Mensaje visual correcto
					System.out.println("🖨️ IMPRIMIENDO (B/N): " + registro.value());

					// Simulamos tiempo de impresión (3 segundos para diferenciarla de la de color)
					try {
						Thread.sleep(3000);
					} catch (InterruptedException e) {
					}

					System.out.println("✅ Fin impresión B/N. Offset: " + registro.offset());
				}
			}
		} finally {
			consumidor.close();
		}
	}
}
