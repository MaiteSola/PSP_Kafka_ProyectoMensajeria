package org.cuatrovientos.dam.psp.ProyectoMensajeria;

public class Solicitud {
	private String titulo;
	private String documento;
	private String tipo; // "Color" o "B/N"
	private String sender; // Quién envía

	// Constructor vacío
	public Solicitud() {
	}

	// Constructor completo
	public Solicitud(String titulo, String documento, String tipo, String sender) {
		this.titulo = titulo;
		this.documento = documento;
		this.tipo = tipo;
		this.sender = sender;
	}

	// Getters y Setters (Necesarios para que GSON funcione bien)
	public String getTitulo() {
		return titulo;
	}

	public String getDocumento() {
		return documento;
	}

	public String getTipo() {
		return tipo;
	}

	public String getSender() {
		return sender;
	}

	public void setDocumento(String documento) {
		this.documento = documento;
	}

	public void setTitulo(String titulo) {
		this.titulo = titulo;
	}

	public void setTipo(String tipo) {
		this.tipo = tipo;
	}

	public void setSender(String sender) {
		this.sender = sender;
	}

}