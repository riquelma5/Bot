# Bot de Telegram para comprimir videos (Enzonic)

## Archivos
- `bot.py`: programa del bot.
- `requirements.txt`: dependencias Python.
- `.env.example`: variables que debes configurar como variables de entorno en el panel.

## Antes de instalar
Este paquete es una base de prueba. No garantiza videos de 1 GB en el plan gratuito.

La API estándar de Telegram limita la descarga de archivos por bots a 20 MB y el envío a 50 MB. Para superar esos límites hace falta ejecutar el servidor local oficial de Telegram Bot API y configurar `LOCAL_BOT_API=true` junto con las URL locales. Eso es un servicio separado; este paquete NO lo instala ni lo inicia.

Además, el servidor que indicaste tiene 1 GB de disco. Un video original cercano a 1 GB más el video resultante y temporales no caben de forma segura en ese disco. Se necesita más almacenamiento temporal que el tamaño del archivo original, preferiblemente varios GB.

FFmpeg es un programa del sistema, no un paquete Python. Ponerlo en `requirements.txt` no lo instala. El alojamiento debe proporcionar FFmpeg o permitir instalar/ejecutar un binario compatible.

## Configuración inicial
1. Sube `bot.py` y `requirements.txt` a la carpeta principal del servidor.
2. En Startup, el archivo principal debe ser `bot.py`.
3. En las variables de entorno del panel, crea `BOT_TOKEN` con el token de BotFather. No lo publiques ni lo envíes por chat.
4. Deja `LOCAL_BOT_API=false` mientras no exista el servidor local oficial de Telegram Bot API.
5. Inicia el servidor y revisa los registros.

## Límites iniciales prudentes
Los valores de ejemplo son 19 MB de entrada y 49 MB de salida para no exceder la API estándar. No aumentes esos límites hasta comprobar una API local funcional y almacenamiento suficiente.

## Comandos
- `/start`: iniciar.
- `/settings`: elegir 144p, 240p o 360p y el perfil de compresión.

El bot procesa un trabajo a la vez y elimina los archivos temporales al terminar.
