package org.cuatrovientos.dam.psp.ProyectoMensajeria;

import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import com.google.gson.Gson;
import java.time.Duration;
import java.util.*;

public class ServicioTransformador {

	public static void main(String[] args) {

		System.out.println(">>> INICIANDO SERVICIO TRANSFORMADOR...");

		// -----------------------------------------------------
		// 1. CONFIGURACIÓN DEL CONSUMIDOR (Lectura)
		// -----------------------------------------------------
		Properties propsConsumer = new Properties();
		propsConsumer.setProperty(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, AppConfig.KAFKA_SERVER);

		propsConsumer.setProperty(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
		propsConsumer.setProperty(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());

		propsConsumer.setProperty(ConsumerConfig.GROUP_ID_CONFIG, AppConfig.GROUP_TRANSFORMADOR);

		propsConsumer.setProperty(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

		// -----------------------------------------------------
		// 2. CONFIGURACIÓN DEL PRODUCTOR (Envío)
		// -----------------------------------------------------
		Properties propsProducer = new Properties();
		propsProducer.setProperty(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, AppConfig.KAFKA_SERVER);

		propsProducer.setProperty(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
		propsProducer.setProperty(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());

		// 3. INICIALIZAR RECURSOS
		// Usamos try-with-resources no es posible aqui facilmente por el while(true),
		// asi que cerraremos en el finally.
		KafkaConsumer<String, String> consumidor = null;
		KafkaProducer<String, String> productor = null;
		Gson gson = new Gson();

		try {
			consumidor = new KafkaConsumer<>(propsConsumer);
			productor = new KafkaProducer<>(propsProducer);

			consumidor.subscribe(Collections.singleton(AppConfig.TOPIC_ENTRADA));
			System.out.println(">>> Transformador conectado y esperando en: " + AppConfig.TOPIC_ENTRADA);

			while (true) {

				ConsumerRecords<String, String> registros = consumidor.poll(Duration.ofMillis(1000)); // Subido a 1000ms
																										// para no
																										// saturar
																										// consola si
																										// está vacío

				for (ConsumerRecord<String, String> registro : registros) {

					try {
						String jsonRecibido = registro.value();
						System.out.println("Recibido mensaje crudo: " + jsonRecibido);

						// A. Convertir JSON a Objeto
						Solicitud solicitudOriginal = gson.fromJson(jsonRecibido, Solicitud.class);

						// Validación básica (por si llega null)
						if (solicitudOriginal == null || solicitudOriginal.getDocumento() == null) {
							System.err.println("Error: Mensaje recibido nulo o incompleto.");
							continue; // Saltamos al siguiente
						}

						System.out.println("Procesando solicitud de: " + solicitudOriginal.getSender());

						// B. Dividir texto (máx 400 chars)
						List<String> paginas = dividirTexto(solicitudOriginal.getDocumento(), 400);

						// C. Elegir Topic destino de forma EXPLÍCITA
						String topicDestino = null;

						if ("Color".equalsIgnoreCase(solicitudOriginal.getTipo())) {
						    topicDestino = AppConfig.TOPIC_COLOR;
						} 
						else if ("B/N".equalsIgnoreCase(solicitudOriginal.getTipo())) {
						    topicDestino = AppConfig.TOPIC_BN;
						} 
						else {
						    // Si llega algo raro (ni Color ni B/N), avisamos y saltamos
						    System.err.println("⚠️ ALERTA: Tipo de impresión desconocido: " + solicitudOriginal.getTipo());
						    continue; // Saltamos al siguiente mensaje del bucle
						}

						// D. Enviar páginas
						int numPagina = 1;
						for (String textoPagina : paginas) {
							Solicitud trabajoImprenta = new Solicitud(
									solicitudOriginal.getTitulo() + " (Pág " + numPagina + ")", textoPagina,
									solicitudOriginal.getTipo(), solicitudOriginal.getSender());

							String jsonAEnviar = gson.toJson(trabajoImprenta);

							ProducerRecord<String, String> envio = new ProducerRecord<>(topicDestino,
									solicitudOriginal.getSender(), jsonAEnviar);

							productor.send(envio);
							System.out.println(" -> REENVIADO Pág " + numPagina + " a [" + topicDestino + "]");
							numPagina++;
						}

					} catch (Exception e) {
						// Si falla un mensaje, lo imprimimos pero NO paramos el bucle
						System.err.println("!!! Error procesando un mensaje concreto: " + e.getMessage());
						e.printStackTrace();
					}
				}
			}
		} catch (Exception e) {
			System.err.println("!!! Error CRÍTICO en la conexión Kafka: " + e.getMessage());
			e.printStackTrace();
		} finally {

			if (consumidor != null)
				consumidor.close();
			if (productor != null)
				productor.close();
			System.out.println("Servicio cerrado.");
		}
	}

	private static List<String> dividirTexto(String texto, int max) {
		List<String> partes = new ArrayList<>();
		if (texto == null || texto.isEmpty())
			return partes;

		int longitud = texto.length();
		for (int i = 0; i < longitud; i += max) {
			partes.add(texto.substring(i, Math.min(longitud, i + max)));
		}
		return partes;
	}
}