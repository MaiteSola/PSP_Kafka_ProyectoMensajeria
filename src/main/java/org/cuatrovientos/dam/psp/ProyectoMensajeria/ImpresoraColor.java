package org.cuatrovientos.dam.psp.ProyectoMensajeria;

import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.common.serialization.StringDeserializer;
import java.time.Duration;
import java.util.*;

public class ImpresoraColor {

    public static void main(String[] args) {
        System.out.println(">>> INICIANDO IMPRESORA COLOR...");

        Properties props = new Properties();
        props.setProperty(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, AppConfig.KAFKA_SERVER);
        props.setProperty(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.setProperty(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        
        // GROUP ID: Todas las impresoras de color son del mismo equipo
        props.setProperty(ConsumerConfig.GROUP_ID_CONFIG, AppConfig.GROUP_IMPRESORAS_COLOR);
        props.setProperty(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

        KafkaConsumer<String, String> consumidor = new KafkaConsumer<>(props);

        try {
            // Suscribirse SOLO al topic de color
            consumidor.subscribe(Collections.singleton(AppConfig.TOPIC_COLOR));

            while (true) {
                ConsumerRecords<String, String> registros = consumidor.poll(Duration.ofMillis(1000));
                for (ConsumerRecord<String, String> registro : registros) {
                    
                    System.out.println("🖨️ IMPRIMIENDO (Color): " + registro.value());
                    
                    // Simulamos tiempo de impresión
                    try { Thread.sleep(2000); } catch (InterruptedException e) {}
                    
                    System.out.println("✅ Fin impresión. Offset: " + registro.offset());
                }
            }
        } finally {
            consumidor.close();
        }
    }
}
