
🎬 Bot de Telegram para comprimir videos a 360p

Bot privado de Telegram diseñado para comprimir videos automáticamente, reduciendo su tamaño y manteniendo un equilibrio entre velocidad, calidad de imagen y espacio de almacenamiento.

✨ Características principales

* 🎥 Compresión de videos a diferentes resoluciones, incluyendo 144p, 240p y 360p.
* ⚖️ Tres niveles de calidad: pequeño, equilibrado y mejor calidad.
* 🚀 Codificación H.264 mediante FFmpeg.
* 📐 Conservación de la proporción original del video (vertical, horizontal o cuadrado).
* 📊 Barra de progreso con porcentaje, velocidad y cantidad de MB procesados.
* 📥 Descarga de videos mediante MTProto.
* 📤 Envío automático del video comprimido por Telegram.
* 📋 Sistema de cola para procesar varios videos.
* ❌ Botón para cancelar tareas.
* ⚙️ Menú de ajustes para seleccionar resolución y calidad.
* 🔍 Diagnóstico del sistema y disponibilidad de aceleración por hardware.
* 💾 Persistencia de la cola mediante SQLite.
* 📝 Conservación del nombre original del archivo, cambiando la extensión cuando sea necesario.

🛠️ Tecnologías utilizadas

* Python 3
* Telethon
* FFmpeg
* SQLite
* cryptg

📋 Requisitos

* Python 3.13 o compatible.
* FFmpeg instalado.
* Una cuenta de Telegram.
* Token de un bot de Telegram.
* API ID y API HASH de Telegram.

⚙️ Configuración

1. Clonar el repositorio

git clone URL_DE_TU_REPOSITORIO
cd NOMBRE_DEL_REPOSITORIO

2. Instalar dependencias

pip install -r requirements.txt

3. Configurar variables de entorno

Configura las siguientes variables en el entorno donde ejecutes el bot:

BOT_TOKEN=TU_TOKEN
API_ID=TU_API_ID
API_HASH=TU_API_HASH
MAX_INPUT_MB=1500
MAX_OUTPUT_MB=1500

No publiques nunca tu token, API HASH ni otros datos privados.

4. Ejecutar el bot

python3 -u bot.py

🤖 Comandos disponibles

* /start — Iniciar el bot.
* /ajustes — Configurar resolución y calidad.
* /cola — Consultar los videos pendientes.
* /diagnostico — Revisar el estado del sistema.

📂 Almacenamiento

El bot utiliza SQLite para conservar la información de la cola de procesamiento.

Directorio de trabajo:

/data/app/video_bot_data

⚡ Rendimiento

El bot utiliza FFmpeg con codificación H.264 y ajustes orientados a equilibrar velocidad, calidad y tamaño del archivo.

La velocidad de compresión depende de los recursos de CPU, memoria y disponibilidad de aceleración por hardware del servidor.

🔒 Privacidad

Este proyecto está pensado para uso privado. El acceso puede limitarse a usuarios autorizados.

📌 Estado del proyecto

Proyecto en desarrollo y optimización continua, con especial atención a la velocidad de procesamiento, estabilidad de la cola y manejo de archivos grandes.

⸻

Desarrollado para comprimir videos desde Telegram de forma sencilla y eficiente.