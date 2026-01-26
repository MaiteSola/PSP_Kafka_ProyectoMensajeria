package org.cuatrovientos.dam.psp.ProyectoMensajeria;

import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.serialization.StringSerializer;
import com.google.gson.Gson;
import java.util.Properties;
import java.util.Scanner;


public class EmpleadoProducer {

	public static void main(String[] args) {
		System.out.println(">>> INICIANDO APLICACIÓN DE EMPLEADO (Productor)...");

		Properties props = new Properties();
		props.setProperty(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, AppConfig.KAFKA_SERVER);
		props.setProperty(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
		props.setProperty(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());

		// Configuración extra para que no se quede colgado eternamente si falla
		props.setProperty(ProducerConfig.MAX_BLOCK_MS_CONFIG, "5000"); // Esperar máx 5 seg

		KafkaProducer<String, String> productor = new KafkaProducer<>(props);
		Gson gson = new Gson();
		Scanner scanner = new Scanner(System.in);

		try {
			boolean continuar = true;

			while (continuar) {
				System.out.println("\n--- NUEVA SOLICITUD DE IMPRESIÓN ---");

				System.out.print("1. ¿Quién eres? (Sender): ");
				String sender = scanner.nextLine();

				while (sender.isEmpty()) {
					sender = scanner.nextLine();
				}

				System.out.print("2. ¿Tipo de impresión? (Escribe 'Color' o 'BN'): ");
				String tipo = scanner.nextLine();
				if (tipo.equalsIgnoreCase("bn") || tipo.equalsIgnoreCase("b/n")) {
					tipo = "B/N";
				} else {
					tipo = "Color";
				}

				System.out.print("3. Contenido del documento: ");
				String documento = scanner.nextLine();

				Solicitud solicitud = new Solicitud("Documento de " + sender, documento, tipo, sender);
				String jsonMensaje = gson.toJson(solicitud);

				ProducerRecord<String, String> record = new ProducerRecord<>(AppConfig.TOPIC_ENTRADA,
						solicitud.getSender(), jsonMensaje);

				System.out.print(">> Enviando a Kafka... ");
				productor.send(record).get();

				System.out.println("✅ ¡CONFIRMADO! Kafka ha recibido el mensaje.");

				System.out.print("\n¿Enviar otro documento? (s/n): ");
				String respuesta = scanner.next();
				scanner.nextLine();

				if (respuesta.equalsIgnoreCase("n")) {
					continuar = false;
				}
			}

		} catch (Exception e) {
			System.err.println("\n🛑 ERROR DE CONEXIÓN: No se pudo enviar el mensaje.");
			System.err.println("Causa: " + e.getMessage());
			System.err.println("-> Asegúrate de que la ventana negra del Servidor Kafka sigue abierta.");
		} finally {
			System.out.println("Cerrando aplicación...");
			productor.close();
			scanner.close();
		}
	}
}