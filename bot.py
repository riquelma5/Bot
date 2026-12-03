# -*- coding: utf-8 -*-
import asyncio
import json
import logging
import os
import platform
import shutil
import sqlite3
import tempfile
import time
from pathlib import Path

from telethon import TelegramClient, events, Button, functions, types, utils
from telethon.sessions import StringSession
from telethon.errors import MessageNotModifiedError

# =========================================================
# CONFIGURACION
# =========================================================

BOT_TOKEN = os.getenv("BOT_TOKEN", "").strip()
API_ID = os.getenv("API_ID", "").strip()
API_HASH = os.getenv("API_HASH", "").strip()

ALLOWED_USERS = {1221588374}

FFMPEG = os.getenv("FFMPEG_PATH", "ffmpeg")
FFPROBE = os.getenv("FFPROBE_PATH", "ffprobe")

# Se detecta automáticamente si el servidor permite usar GPU.
ACTIVE_VIDEO_ENCODER = "libx264"
ACTIVE_ENCODER_LABEL = "H.264 por CPU (libx264)"

MAX_INPUT_MB = int(os.getenv("MAX_INPUT_MB", "600"))
MAX_OUTPUT_MB = int(os.getenv("MAX_OUTPUT_MB", "1500"))

DOWNLOAD_INACTIVITY_TIMEOUT = int(
    os.getenv("DOWNLOAD_INACTIVITY_TIMEOUT", "180")
)

# Directorio persistente para la base de datos y archivos temporales.
WORK_DIR = Path(
    os.getenv("WORK_DIR", "/data/app/video_bot_data")
)

DB_PATH = WORK_DIR / "queue.sqlite3"

VIDEO_EXTENSIONS = {
    ".mp4", ".mov", ".mkv", ".webm",
    ".avi", ".m4v", ".mpeg", ".mpg"
}

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s"
)

log = logging.getLogger("video-compressor")

if not BOT_TOKEN or not API_ID or not API_HASH:
    raise RuntimeError(
        "Faltan BOT_TOKEN, API_ID o API_HASH."
    )

client = TelegramClient(
    StringSession(),
    int(API_ID),
    API_HASH,
    auto_reconnect=True,
    connection_retries=None,
    retry_delay=5
)

user_settings = {}
current_job_task = None
current_job_id = None
worker_task = None

# =========================================================
# BASE DE DATOS Y COLA PERSISTENTE
# =========================================================

def db_connect():
    conn = sqlite3.connect(DB_PATH, timeout=30)
    conn.row_factory = sqlite3.Row
    return conn

def init_database():
    WORK_DIR.mkdir(parents=True, exist_ok=True)

    with db_connect() as conn:
        conn.execute("""
            CREATE TABLE IF NOT EXISTS jobs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                chat_id INTEGER NOT NULL,
                message_id INTEGER NOT NULL,
                file_name TEXT NOT NULL,
                file_size INTEGER NOT NULL,
                settings TEXT NOT NULL,
                status TEXT NOT NULL DEFAULT 'pending',
                created_at REAL NOT NULL,
                batch_number INTEGER,
                UNIQUE(chat_id, message_id)
            )
        """)

        # Migración segura para bases de datos creadas con versiones anteriores.
        columns = {
            row[1] for row in conn.execute("PRAGMA table_info(jobs)").fetchall()
        }
        if "batch_number" not in columns:
            conn.execute("ALTER TABLE jobs ADD COLUMN batch_number INTEGER")

        conn.execute("""
            CREATE INDEX IF NOT EXISTS jobs_status_order
            ON jobs(status, id)
        """)

        conn.execute("""
            CREATE TABLE IF NOT EXISTS bot_state (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL
            )
        """)

        # Si el servidor se reinició durante un trabajo,
        # ese video vuelve a quedar pendiente.
        conn.execute("""
            UPDATE jobs
            SET status = 'pending'
            WHERE status = 'processing'
        """)

        conn.commit()

def get_state(key):
    with db_connect() as conn:
        row = conn.execute(
            "SELECT value FROM bot_state WHERE key = ?",
            (key,)
        ).fetchone()

    return row["value"] if row else None

def set_state(key, value):
    with db_connect() as conn:
        conn.execute("""
            INSERT INTO bot_state(key, value)
            VALUES (?, ?)
            ON CONFLICT(key)
            DO UPDATE SET value = excluded.value
        """, (key, str(value)))
        conn.commit()

def add_job(message):
    user_id = message.sender_id

    file_name = (
        message.file.name
        if message.file and message.file.name
        else "video.mp4"
    )
    file_size = (
        message.file.size
        if message.file and message.file.size
        else 0
    )
    settings = get_preferences(user_id).copy()

    with db_connect() as conn:
        # Serializa las altas simultáneas para que no reciban el mismo número.
        conn.execute("BEGIN IMMEDIATE")
        # Si ya no hay trabajos pendientes ni activos, comienza una nueva tanda.
        active = conn.execute("""
            SELECT COUNT(*) AS amount FROM jobs
            WHERE status IN ('pending', 'processing')
        """).fetchone()["amount"]

        row_existing = conn.execute("""
            SELECT id, status, batch_number FROM jobs
            WHERE chat_id = ? AND message_id = ?
        """, (message.chat_id, message.id)).fetchone()

        if row_existing:
            return row_existing["batch_number"] or row_existing["id"], False, row_existing["status"]

        if active == 0:
            batch_number = 1
        else:
            state_row = conn.execute(
                "SELECT value FROM bot_state WHERE key = 'batch_counter'"
            ).fetchone()
            active_max_row = conn.execute("""
                SELECT COALESCE(MAX(batch_number), 0) AS amount FROM jobs
                WHERE status IN ('pending', 'processing')
            """).fetchone()
            previous = int(state_row["value"]) if state_row else 0
            previous = max(previous, active_max_row["amount"] or 0)
            batch_number = previous + 1

        conn.execute("""
            INSERT INTO bot_state(key, value) VALUES ('batch_counter', ?)
            ON CONFLICT(key) DO UPDATE SET value = excluded.value
        """, (str(batch_number),))

        cursor = conn.execute("""
            INSERT INTO jobs (
                chat_id, message_id, file_name, file_size,
                settings, status, created_at, batch_number
            ) VALUES (?, ?, ?, ?, ?, 'pending', ?, ?)
        """, (
            message.chat_id, message.id, file_name, file_size,
            json.dumps(settings), time.time(), batch_number
        ))
        conn.commit()

        row = conn.execute("""
            SELECT id, status, batch_number FROM jobs
            WHERE chat_id = ? AND message_id = ?
        """, (message.chat_id, message.id)).fetchone()

    return row["batch_number"] or row["id"], cursor.rowcount == 1, row["status"]

def display_job_number(job):
    return job.get("batch_number") or job["id"]

def get_next_job():
    with db_connect() as conn:
        row = conn.execute("""
            SELECT *
            FROM jobs
            WHERE status = 'pending'
            ORDER BY id ASC
            LIMIT 1
        """).fetchone()

    return dict(row) if row else None

def set_job_status(job_id, status):
    with db_connect() as conn:
        conn.execute(
            "UPDATE jobs SET status = ? WHERE id = ?",
            (status, job_id)
        )
        conn.commit()

def get_queue_counts():
    counts = {
        "pending": 0,
        "processing": 0,
        "done": 0,
        "failed": 0,
        "cancelled": 0
    }

    with db_connect() as conn:
        rows = conn.execute("""
            SELECT status, COUNT(*) AS amount
            FROM jobs
            GROUP BY status
        """).fetchall()

    for row in rows:
        counts[row["status"]] = row["amount"]

    return counts

def get_pending_jobs(limit=10):
    with db_connect() as conn:
        rows = conn.execute("""
            SELECT id, file_name, file_size, batch_number
            FROM jobs
            WHERE status = 'pending'
            ORDER BY id ASC
            LIMIT ?
        """, (limit,)).fetchall()

    return [dict(row) for row in rows]

def update_message_cursor(message_id):
    old = get_state("last_seen_id")

    if old is None or message_id > int(old):
        set_state("last_seen_id", message_id)

# =========================================================
# PREFERENCIAS
# =========================================================

DEFAULT_SETTINGS = {
    "height": 360,
    "quality": "balanced"
}

QUALITY_OPTIONS = {
    "small": {
        "name": "Menor tamaño",
        "crf": 30
    },
    "balanced": {
        "name": "Equilibrada",
        "crf": 24
    },
    "best": {
        "name": "Mejor calidad",
        "crf": 24
    }
}

def get_preferences(user_id):
    if user_id not in user_settings:
        user_settings[user_id] = DEFAULT_SETTINGS.copy()

    return user_settings[user_id]

def keyboard(user_id):
    prefs = get_preferences(user_id)

    buttons = []

    row = []

    for height in [144, 240, 360]:
        mark = " ✅" if prefs["height"] == height else ""

        row.append(
            Button.inline(
                f"{height}p{mark}",
                data=f"height:{height}".encode()
            )
        )

    buttons.append(row)

    row = []

    for key, option in QUALITY_OPTIONS.items():
        mark = " ✅" if prefs["quality"] == key else ""

        row.append(
            Button.inline(
                option["name"] + mark,
                data=f"quality:{key}".encode()
            )
        )

    buttons.append(row)

    return buttons

def settings_text(user_id):
    prefs = get_preferences(user_id)
    quality = QUALITY_OPTIONS[prefs["quality"]]["name"]

    return (
        "⚙️ **Configuración del compresor**\n\n"
        f"📺 Resolución: **{prefs['height']}p**\n"
        f"🎚 Calidad: **{quality}**\n\n"
        "Selecciona los botones para cambiar tus preferencias."
    )

# =========================================================
# MENSAJES Y PROGRESO
# =========================================================

def cancel_keyboard(job_id=None):
    return [[
        Button.inline(
            "❌ Cancelar este video",
            data=(f"cancel_job:{job_id}".encode() if job_id is not None else b"cancel_job:0")
        )
    ], [
        Button.inline(
            "📋 Ver cola",
            data=b"show_queue"
        )
    ]]

def main_keyboard():
    return [[
        Button.inline("⚙️ Ajustes", data=b"settings"),
        Button.inline("📋 Ver cola", data=b"show_queue")
    ]]

def format_time(seconds):
    seconds = max(0, int(seconds))
    minutes, secs = divmod(seconds, 60)
    hours, minutes = divmod(minutes, 60)

    if hours:
        return f"{hours:02d}:{minutes:02d}:{secs:02d}"

    return f"{minutes:02d}:{secs:02d}"

def progress_bar(percent, width=12):
    if percent is None:
        return "▰" * 3 + "▱" * (width - 3)

    filled = int(
        width * max(0, min(100, percent)) / 100
    )

    return "▰" * filled + "▱" * (width - filled)

class ProgressReporter:

    def __init__(self, status, stage, job_id=None):
        self.status = status
        self.stage = stage
        self.job_id = job_id

        self.current = 0
        self.total = 0
        self.speed = 0

        self.started = time.monotonic()
        self.last_update = 0

        self.last_callback_time = time.monotonic()
        self.last_callback_bytes = 0

        self.pending = None
        self.percent_override = None
        self.last_file_size = 0

    def callback(self, current, total):
        now = time.monotonic()

        if current > self.last_callback_bytes:
            elapsed = now - self.last_callback_time

            if elapsed > 0:
                self.speed = (
                    current - self.last_callback_bytes
                ) / elapsed

            self.last_callback_time = now
            self.last_callback_bytes = current

        self.current = current
        self.total = total or 0

        if now - self.last_update >= 4:
            self.schedule_update()

    def schedule_update(self):
        if self.pending is None or self.pending.done():
            self.pending = asyncio.create_task(self.update())

    async def update(self, force=False):
        now = time.monotonic()

        if not force and now - self.last_update < 4:
            return

        self.last_update = now

        elapsed = now - self.started

        current_mb = self.current / (1024 * 1024)
        total_mb = self.total / (1024 * 1024)
        speed_mb = self.speed / (1024 * 1024)

        if self.percent_override is not None:
            percent = self.percent_override
            percent_text = f"{percent:.1f}%"
            bar = progress_bar(percent)
            amount = f"{current_mb:.1f} MB generados"

        elif self.total > 0:
            percent = min(
                100,
                self.current * 100 / self.total
            )

            percent_text = f"{percent:.1f}%"
            bar = progress_bar(percent)
            amount = f"{current_mb:.1f} / {total_mb:.1f} MB"

        else:
            percent_text = "Calculando"
            bar = progress_bar(None)
            amount = f"{current_mb:.1f} MB"

        text = (
            f"⏳ **{self.stage}**\n\n"
            f"{bar} **{percent_text}**\n"
            f"📦 {amount}\n"
            f"🚀 Velocidad: {speed_mb:.2f} MB/s\n"
            f"🕒 Tiempo: {format_time(elapsed)}"
        )

        try:
            await self.status.edit(
                text,
                buttons=cancel_keyboard(self.job_id)
            )

        except MessageNotModifiedError:
            pass

        except Exception as exc:
            log.debug("Error actualizando progreso: %s", exc)

    async def close(self):
        # Evita que una actualización antigua llegue después de cambiar de etapa.
        if self.pending and not self.pending.done():
            self.pending.cancel()
            await asyncio.gather(self.pending, return_exceptions=True)

async def safe_edit(status, text, buttons=None):
    try:
        await status.edit(text, buttons=buttons)

    except MessageNotModifiedError:
        pass

    except Exception as exc:
        log.warning("Error editando mensaje: %s", exc)

# =========================================================
# DETECCION DEL TIPO DE VIDEO
# =========================================================

def is_video_message(message):
    if not message or not message.file:
        return False

    extension = Path(
        message.file.name or ""
    ).suffix.lower()

    mime_type = message.file.mime_type or ""

    return (
        mime_type.startswith("video/")
        or extension in VIDEO_EXTENSIONS
        or bool(message.video)
    )

# =========================================================
# DESCARGA CON VIGILANCIA Y COMPROBACION
# =========================================================

async def download_with_watchdog(message, destination, status, job_id):

    reporter = ProgressReporter(
        status,
        "Descargando video mediante MTProto",
        job_id
    )

    # Obtener la ubicación MTProto del documento y su centro de datos.
    dc_id, input_location = utils.get_input_location(message.document)

    download_task = asyncio.create_task(
        client.download_file(
            input_location,
            file=str(destination),
            part_size_kb=512,
            file_size=message.file.size or None,
            progress_callback=reporter.callback,
            dc_id=dc_id
        )
    )

    try:
        while not download_task.done():

            done, _ = await asyncio.wait(
                {download_task},
                timeout=10
            )

            if done:
                break

            inactive = (
                time.monotonic()
                - reporter.last_callback_time
            )

            if inactive >= DOWNLOAD_INACTIVITY_TIMEOUT:
                download_task.cancel()

                await asyncio.gather(
                    download_task,
                    return_exceptions=True
                )

                raise TimeoutError(
                    "La descarga dejó de avanzar durante "
                    f"{DOWNLOAD_INACTIVITY_TIMEOUT} segundos."
                )

        result = await download_task

        # Telethon normalmente devuelve la ruta, pero
        # comprobamos también el archivo en disco.
        downloaded_path = destination

        if isinstance(result, (str, os.PathLike)):
            returned_path = Path(result)

            if returned_path.is_file():
                downloaded_path = returned_path

        if not downloaded_path.is_file():
            candidates = [
                p for p in destination.parent.iterdir()
                if p.is_file()
            ]

            if len(candidates) == 1:
                downloaded_path = candidates[0]

        if not downloaded_path.is_file():
            raise RuntimeError(
                "Telethon terminó la descarga, pero no "
                "se encontró el archivo en la carpeta temporal."
            )

        actual_size = downloaded_path.stat().st_size
        expected_size = message.file.size or 0

        if actual_size <= 0:
            raise RuntimeError(
                "El archivo descargado está vacío."
            )

        if expected_size and actual_size < expected_size:
            raise RuntimeError(
                "Descarga incompleta: se recibieron "
                f"{actual_size / (1024 * 1024):.1f} MB de "
                f"{expected_size / (1024 * 1024):.1f} MB."
            )

        await reporter.update(force=True)

        return downloaded_path

    except asyncio.CancelledError:
        download_task.cancel()

        await asyncio.gather(
            download_task,
            return_exceptions=True
        )

        raise

    finally:
        if not download_task.done():
            download_task.cancel()
            await asyncio.gather(download_task, return_exceptions=True)
        await reporter.close()

# =========================================================
# DURACION DEL VIDEO
# =========================================================

async def get_video_duration(path):

    if not shutil.which(FFPROBE):
        return None

    try:
        process = await asyncio.create_subprocess_exec(
            FFPROBE,
            "-v", "error",
            "-show_entries", "format=duration",
            "-of", "json",
            str(path),
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE
        )

        stdout, _ = await asyncio.wait_for(
            process.communicate(),
            timeout=20
        )

        if process.returncode != 0:
            return None

        data = json.loads(
            stdout.decode("utf-8", errors="ignore")
        )

        return float(data["format"]["duration"])

    except Exception as exc:
        log.warning("Error obteniendo duración: %s", exc)
        return None

# =========================================================
# CONFIGURACION FFMPEG
# =========================================================

def ffmpeg_args(src, dst, prefs, encoder=None, video_bitrate_kbps=None):

    quality = QUALITY_OPTIONS[prefs["quality"]]
    height = prefs["height"]
    encoder = encoder or ACTIVE_VIDEO_ENCODER

    # El filtro mantiene la relación de aspecto original.
    # -2 calcula automáticamente la otra dimensión y la deja par.
    video_filter = (
        f"scale=w='trunc({height}*dar/2)*2':h={height},"
        "setsar=1"
    )

    if encoder == "h264_nvenc":
        video_codec_args = [
            "-c:v", "h264_nvenc",
            "-preset", "p4",
            "-rc", "vbr",
            "-cq", str(quality["crf"]),
            "-b:v", "0"
        ]
        pixel_format = "yuv420p"

    elif encoder == "h264_qsv":
        video_codec_args = [
            "-c:v", "h264_qsv",
            "-preset", "medium",
            "-global_quality", str(quality["crf"])
        ]
        pixel_format = "nv12"

    else:
        video_codec_args = [
            "-c:v", "libx264",
            "-preset", "ultrafast",
            "-threads", "2"
        ]

        if video_bitrate_kbps:
            # Bitrate medio calculado para acercarse al objetivo de tamaño.
            # El límite máximo reduce los picos sin cambiar el preset rápido.
            video_codec_args += [
                "-b:v", f"{video_bitrate_kbps}k",
                "-maxrate", f"{int(video_bitrate_kbps * 1.15)}k",
                "-bufsize", f"{int(video_bitrate_kbps * 2)}k"
            ]
        else:
            # Si no se puede conocer la duración, se conserva CRF automático.
            video_codec_args += ["-crf", str(quality["crf"])]

        pixel_format = "yuv420p"

    return [
        FFMPEG,
        "-hide_banner",
        "-loglevel", "error",
        "-y",
        "-i", str(src),
        "-map", "0:v:0",
        "-map", "0:a?",
        "-vf", video_filter,
        *video_codec_args,
        "-pix_fmt", pixel_format,
        "-c:a", "aac",
        "-b:a", "96k",
        "-movflags", "+faststart",
        "-progress", "pipe:1",
        "-stats_period", "1",
        "-nostats",
        str(dst)
    ]


async def detect_video_encoder():
    """
    Prueba codificadores reales, no solo su presencia en la lista de FFmpeg.
    Si el servidor no tiene GPU/controladores accesibles, usa libx264.
    """
    global ACTIVE_VIDEO_ENCODER, ACTIVE_ENCODER_LABEL

    candidates = [
        ("h264_nvenc", "NVIDIA NVENC"),
        ("h264_qsv", "Intel Quick Sync")
    ]

    if not shutil.which(FFMPEG):
        ACTIVE_VIDEO_ENCODER = "libx264"
        ACTIVE_ENCODER_LABEL = "H.264 por CPU (FFmpeg no encontrado)"
        log.warning("No se encontró FFmpeg; no se puede probar aceleración.")
        return

    for encoder, label in candidates:
        try:
            process = await asyncio.create_subprocess_exec(
                FFMPEG,
                "-hide_banner",
                "-loglevel", "error",
                "-f", "lavfi",
                "-i", "color=c=black:s=128x128:r=1",
                "-frames:v", "1",
                "-an",
                "-c:v", encoder,
                "-f", "null",
                "-",
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE
            )

            _, stderr = await asyncio.wait_for(
                process.communicate(),
                timeout=15
            )

            if process.returncode == 0:
                ACTIVE_VIDEO_ENCODER = encoder
                ACTIVE_ENCODER_LABEL = label
                log.info("Aceleración de video disponible: %s", label)
                return

            log.info(
                "%s no está disponible en este servidor: %s",
                label,
                stderr.decode("utf-8", errors="replace")[-500:]
            )

        except Exception as exc:
            log.info("No se pudo probar %s: %s", label, exc)

    ACTIVE_VIDEO_ENCODER = "libx264"
    ACTIVE_ENCODER_LABEL = "H.264 por CPU (libx264)"
    log.info("No hay aceleración GPU utilizable; se usará libx264.")

# =========================================================
# CANCELACION FFMPEG
# =========================================================

async def stop_process(process):

    if process is None or process.returncode is not None:
        return

    try:
        process.terminate()

        await asyncio.wait_for(
            process.wait(),
            timeout=5
        )

    except asyncio.TimeoutError:
        process.kill()
        await process.wait()

    except ProcessLookupError:
        pass

# =========================================================
# COMPRESION CON PROGRESO
# =========================================================

async def _compress_video_once(src, dst, prefs, status, encoder, job_id):

    duration = await get_video_duration(src)

    reporter = ProgressReporter(
        status,
        "Comprimiendo video con FFmpeg",
        job_id
    )

    # Objetivo de salida: 145 MiB para dejar margen bajo el máximo de 150 MB.
    # Se reserva espacio para audio y contenedor; el resto se asigna al video.
    target_size_bytes = 145 * 1024 * 1024
    video_bitrate_kbps = None

    if duration and duration > 0 and encoder == "libx264":
        usable_bits = target_size_bytes * 8 * 0.97
        total_kbps = usable_bits / duration / 1000
        video_bitrate_kbps = max(120, int(total_kbps - 96))
        log.info(
            "Bitrate automático: %s kbps de video para objetivo de 145 MiB "
            "(duración %.1f s).",
            video_bitrate_kbps,
            duration
        )
    else:
        log.warning(
            "No se pudo calcular bitrate por duración o el codificador no es libx264; "
            "se usará el modo de calidad CRF."
        )

    process = await asyncio.create_subprocess_exec(
        *ffmpeg_args(src, dst, prefs, encoder, video_bitrate_kbps),
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE
    )

    stderr_task = asyncio.create_task(
        process.stderr.read()
    )

    try:
        while True:
            line = await process.stdout.readline()

            if not line:
                break

            decoded = line.decode(
                "utf-8",
                errors="ignore"
            ).strip()

            if "=" not in decoded:
                continue

            key, value = decoded.split("=", 1)

            if key == "out_time_us":
                try:
                    processed_seconds = (
                        int(value) / 1_000_000
                    )

                    if duration and duration > 0:
                        reporter.percent_override = min(
                            100,
                            processed_seconds * 100 / duration
                        )

                    try:
                        file_size = dst.stat().st_size
                    except OSError:
                        file_size = 0

                    now = time.monotonic()
                    elapsed = now - reporter.last_callback_time

                    if elapsed > 0:
                        reporter.speed = (
                            file_size - reporter.last_file_size
                        ) / elapsed

                    reporter.last_file_size = file_size
                    reporter.last_callback_time = now
                    reporter.current = file_size
                    reporter.total = 0

                    reporter.schedule_update()

                except (ValueError, OSError):
                    pass

            elif key == "progress" and value == "end":
                reporter.percent_override = 100
                reporter.current = (
                    dst.stat().st_size if dst.exists() else 0
                )

        return_code = await process.wait()
        stderr = await stderr_task

        if return_code != 0:
            error_text = stderr.decode(
                "utf-8",
                errors="replace"
            )[-2500:]

            raise RuntimeError(
                "FFmpeg no pudo comprimir el video:\n"
                + error_text
            )

        await reporter.update(force=True)

    except asyncio.CancelledError:
        await stop_process(process)

        if not stderr_task.done():
            stderr_task.cancel()

        await asyncio.gather(
            stderr_task,
            return_exceptions=True
        )

        raise

    finally:
        if process.returncode is None:
            await stop_process(process)
        await reporter.close()


async def compress_video(src, dst, prefs, status, job_id):
    """
    Usa el codificador detectado. Si la GPU falla durante un video,
    reintenta automáticamente con libx264 para no perder el trabajo.
    """
    encoder = ACTIVE_VIDEO_ENCODER

    try:
        await _compress_video_once(src, dst, prefs, status, encoder, job_id)

    except RuntimeError:
        if encoder == "libx264":
            raise

        log.exception(
            "Falló %s durante la compresión; se intentará libx264.",
            ACTIVE_ENCODER_LABEL
        )

        try:
            if dst.exists():
                dst.unlink()
        except OSError:
            pass

        await safe_edit(
            status,
            "⚠️ La aceleración de hardware falló en este video. "
            "Continuaré con el procesador normal.",
            buttons=cancel_keyboard(job_id)
        )

        await _compress_video_once(
            src,
            dst,
            prefs,
            status,
            "libx264",
            job_id
        )



# =========================================================
# ENVIO OPTIMIZADO CON PROGRESO
# =========================================================

async def send_video(message, dst, status, job_id):
    reporter = ProgressReporter(
        status,
        "Enviando video comprimido mediante MTProto",
        job_id
    )

    try:
        # Subir el archivo usando bloques de 512 KB.
        uploaded_file = await client.upload_file(
            str(dst),
            part_size_kb=512,
            file_name=dst.name,
            progress_callback=reporter.callback
        )

        await reporter.update(force=True)

        # Enviar el archivo que ya está subido.
        await client.send_file(
            message.chat_id,
            uploaded_file,
            caption="✅ Video comprimido correctamente.",
            supports_streaming=True,
            reply_to=message.id,
            force_document=False
        )

        await reporter.update(force=True)
    finally:
        await reporter.close()




# =========================================================
# PROCESAR UN VIDEO DE LA COLA
# =========================================================

async def process_job(job):

    chat_id = job["chat_id"]
    message_id = job["message_id"]
    job_id = job["id"]
    visible_number = display_job_number(job)

    message = await client.get_messages(
        chat_id,
        ids=message_id
    )

    if not message or not is_video_message(message):
        raise RuntimeError(
            "No se pudo encontrar el video original en Telegram."
        )

    prefs = json.loads(job["settings"])

    original_name = (
        message.file.name
        or job["file_name"]
        or "video"
    )

    # Conserva el nombre base original, pero normaliza la salida a MP4.
    safe_original_name = str(original_name).replace("\\", "/").split("/")[-1]
    original_stem = Path(safe_original_name).stem.strip() or "video"
    output_name = f"{original_stem}.mp4"

    extension = Path(safe_original_name).suffix.lower()

    if extension not in VIDEO_EXTENSIONS:
        extension = ".mp4"

    status = await client.send_message(
        chat_id,
        f"🎬 **Comenzando video #{visible_number}**\n"
        f"📁 {job['file_name']}",
        reply_to=message_id,
        buttons=cancel_keyboard(job_id)
    )

    try:
        WORK_DIR.mkdir(parents=True, exist_ok=True)

        with tempfile.TemporaryDirectory(
            prefix="video_",
            dir=str(WORK_DIR)
        ) as temp_dir:

            temp_path = Path(temp_dir)

            src = temp_path / f"original{extension}"
            dst = temp_path / output_name

            await safe_edit(
                status,
                f"📥 **Descargando video #{visible_number}...**",
                buttons=cancel_keyboard(job_id)
            )

            src = await download_with_watchdog(
                message,
                src,
                status,
                job_id
            )

            actual_size = src.stat().st_size
            actual_mb = actual_size / (1024 * 1024)

            await safe_edit(
                status,
                f"✅ Descarga terminada: **{actual_mb:.1f} MB**\n"
                "🎬 Preparando compresión...",
                buttons=cancel_keyboard(job_id)
            )

            await compress_video(
                src,
                dst,
                prefs,
                status,
                job_id
            )

            if not dst.exists() or dst.stat().st_size <= 0:
                raise RuntimeError(
                    "FFmpeg no generó un archivo válido."
                )

            output_size = dst.stat().st_size
            output_mb = output_size / (1024 * 1024)

            if output_mb > MAX_OUTPUT_MB:
                raise RuntimeError(
                    f"El video comprimido ocupa {output_mb:.1f} MB "
                    f"y supera el límite de salida de "
                    f"{MAX_OUTPUT_MB} MB."
                )

            await safe_edit(
                status,
                f"✅ Compresión terminada.\n"
                f"📦 Tamaño final: **{output_mb:.1f} MB**\n"
                "📤 Preparando envío...",
                buttons=cancel_keyboard(job_id)
            )

            await send_video(
                message,
                dst,
                status,
                job_id
            )

            await safe_edit(
                status,
                f"✅ **Video #{visible_number} terminado.**\n\n"
                f"📥 Original: {actual_mb:.1f} MB\n"
                f"📤 Comprimido: {output_mb:.1f} MB\n"
                f"📺 Resolución: {prefs['height']}p\n"
                f"🎚 Calidad: "
                f"{QUALITY_OPTIONS[prefs['quality']]['name']}",
                buttons=None
            )

            log.info(
                "Trabajo %s terminado: entrada=%.1f MB salida=%.1f MB",
                job_id,
                actual_mb,
                output_mb
            )

        return True

    except asyncio.CancelledError:
        await safe_edit(
            status,
            f"❌ **Video #{visible_number} cancelado.**\n"
            "Los demás videos de la cola continuarán.",
            buttons=None
        )
        raise

    except Exception as exc:
        log.exception("Error procesando trabajo %s", job_id)

        await safe_edit(
            status,
            f"❌ **No se pudo completar el video #{visible_number}.**\n\n"
            f"{str(exc)[:1200]}",
            buttons=None
        )

        return False

# =========================================================
# MOSTRAR LA COLA
# =========================================================

def queue_text():

    counts = get_queue_counts()
    pending = get_pending_jobs(10)

    lines = [
        "📋 **COLA DE VIDEOS**",
        "",
        f"⏳ En espera: **{counts['pending']}**",
        f"⚙️ En proceso: **{counts['processing']}**",
        f"✅ Terminados: **{counts['done']}**",
        f"❌ Fallidos: **{counts['failed']}**",
        f"🚫 Cancelados: **{counts['cancelled']}**",
        "",
        "**Próximos videos:**"
    ]

    if pending:
        for job in pending:
            size_mb = job["file_size"] / (1024 * 1024)

            lines.append(
                f"• #{job.get('batch_number') or job['id']} — {job['file_name']} "
                f"({size_mb:.1f} MB)"
            )

        if counts["pending"] > 10:
            lines.append(
                f"\n...y {counts['pending'] - 10} más."
            )
    else:
        lines.append("No hay videos esperando.")

    return "\n".join(lines)

# =========================================================
# TRABAJADOR DE LA COLA
# =========================================================

async def queue_worker():

    global current_job_task, current_job_id

    log.info("Trabajador de cola iniciado.")

    while True:

        job = get_next_job()

        if job is None:
            await asyncio.sleep(3)
            continue

        job_id = job["id"]

        set_job_status(job_id, "processing")

        log.info(
            "Comenzando trabajo #%s: %s",
            job_id,
            job["file_name"]
        )

        current_job_id = job_id
        current_job_task = asyncio.create_task(
            process_job(job)
        )

        try:
            success = await current_job_task

            if success:
                set_job_status(job_id, "done")
            else:
                set_job_status(job_id, "failed")

        except asyncio.CancelledError:
            worker_task = asyncio.current_task()
            worker_is_stopping = (
                worker_task is not None
                and worker_task.cancelling() > 0
            )

            if worker_is_stopping:
                # Si Railway detiene/reinicia el proceso mientras se
                # procesa un video, dejarlo pendiente para reintentar
                # cuando vuelva a arrancar el trabajador.
                if current_job_task and not current_job_task.done():
                    current_job_task.cancel()

                if current_job_task:
                    await asyncio.gather(
                        current_job_task,
                        return_exceptions=True
                    )

                set_job_status(job_id, "pending")
                log.info(
                    "Trabajador detenido durante el trabajo #%s; "
                    "se conserva como pendiente para reintento.",
                    job_id
                )
                raise

            # Cancelación solicitada desde el botón del video:
            # se cancela solo el trabajo actual y la cola continúa.
            set_job_status(job_id, "cancelled")
            log.info("Trabajo #%s cancelado por el usuario.", job_id)

        except Exception:
            set_job_status(job_id, "failed")
            log.exception(
                "Error inesperado en trabajo #%s",
                job_id
            )

        finally:
            current_job_task = None
            current_job_id = None

        # Pequeña pausa entre videos.
        await asyncio.sleep(2)

# =========================================================
# INICIALIZAR ESTADO DE RECUPERACION
# =========================================================


async def scan_backlog():

    log.info(
        "Recuperación del historial omitida: "
        "Telegram no permite consultar el historial mediante cuentas de bot."
    )

    last_seen = get_state("last_seen_id")

    if last_seen is None:
        set_state("last_seen_id", 0)
        log.info("Cursor inicial establecido en 0.")

    log.info(
        "La cola persistente conservará todos los trabajos guardados."
    )


# =========================================================
# COMANDO START
# =========================================================

@client.on(events.NewMessage(
    pattern=r"^/start$",
    incoming=True
))
async def start_handler(event):

    if event.sender_id not in ALLOWED_USERS:
        return

    if not event.is_private:
        return

    await event.reply(
        "👋 **Bienvenido al compresor de videos.**\n\n"
        "📹 Envíame uno o varios videos.\n"
        "Los añadiré a una cola y los procesaré uno por uno.\n\n"
        "⚙️ /ajustes — Cambiar resolución y calidad.\n"
        "📋 /cola — Consultar los trabajos pendientes.\n\n"
        "Puedes cerrar Telegram mientras el servidor trabaja.",
        buttons=main_keyboard()
    )

# =========================================================
# COMANDO DIAGNOSTICO
# =========================================================

@client.on(events.NewMessage(
    pattern=r"^/diagnostico$",
    incoming=True
))
async def diagnostic_handler(event):

    if event.sender_id not in ALLOWED_USERS or not event.is_private:
        return

    cpu_name = platform.processor() or "No identificado"

    try:
        with open("/proc/cpuinfo", "r", encoding="utf-8", errors="ignore") as cpu_file:
            for line in cpu_file:
                if line.lower().startswith(("model name", "hardware")):
                    cpu_name = line.split(":", 1)[-1].strip()
                    break
    except OSError:
        pass

    try:
        cpu_count = os.cpu_count() or 1
    except Exception:
        cpu_count = 1

    gpu_status = (
        f"✅ {ACTIVE_ENCODER_LABEL}"
        if ACTIVE_VIDEO_ENCODER != "libx264"
        else "ℹ️ No se detectó aceleración GPU utilizable"
    )
    prefs = get_preferences(event.sender_id)

    await event.reply(
        "🧪 **Diagnóstico del servidor**\n\n"
        f"🖥 Procesador: `{cpu_name}`\n"
        f"⚙️ CPU disponibles: `{cpu_count}`\n"
        f"🎞 Codificador activo: **{ACTIVE_ENCODER_LABEL}**\n"
        f"🚀 Aceleración: {gpu_status}\n"
        f"📦 FFmpeg: `{'Disponible' if shutil.which(FFMPEG) else 'No encontrado'}`\n"
        f"📐 Resolución seleccionada: `{prefs['height']}p`\n"
        f"🎚 Calidad seleccionada: `{QUALITY_OPTIONS[prefs['quality']]['name']}`\n"
        "🖼 Se conservan las proporciones originales."
    )


# =========================================================
# COMANDO AJUSTES
# =========================================================

@client.on(events.NewMessage(
    pattern=r"^/ajustes$",
    incoming=True
))
async def settings_handler(event):

    if event.sender_id not in ALLOWED_USERS:
        return

    if not event.is_private:
        return

    await event.reply(
        settings_text(event.sender_id),
        buttons=keyboard(event.sender_id)
    )

# =========================================================
# COMANDO COLA
# =========================================================

@client.on(events.NewMessage(
    pattern=r"^/cola$",
    incoming=True
))
async def queue_handler(event):

    if event.sender_id not in ALLOWED_USERS:
        return

    if not event.is_private:
        return

    await event.reply(
        queue_text(),
        buttons=main_keyboard()
    )

# =========================================================
# BOTONES
# =========================================================

@client.on(events.CallbackQuery)
async def callback_handler(event):

    global current_job_task

    user_id = event.sender_id

    if user_id not in ALLOWED_USERS:
        await event.answer(
            "No estás autorizado.",
            alert=True
        )
        return

    data = event.data or b""

    if data.startswith(b"cancel_job:"):
        try:
            requested_job_id = int(data.split(b":", 1)[1])
        except (ValueError, IndexError):
            requested_job_id = -1

        if (
            requested_job_id > 0
            and current_job_task
            and not current_job_task.done()
            and current_job_id == requested_job_id
        ):
            await event.answer("Cancelando solamente este video...")
            current_job_task.cancel()
        else:
            await event.answer(
                "Ese video ya no está activo. Los demás trabajos no se cancelaron.",
                alert=True
            )
        return

    if data == b"show_queue":

        await event.answer()

        await event.edit(
            queue_text(),
            buttons=main_keyboard()
        )

        return

    if data == b"settings":

        await event.answer()

        await event.edit(
            settings_text(user_id),
            buttons=keyboard(user_id)
        )

        return

    try:
        text = data.decode("utf-8")
        category, value = text.split(":", 1)

        prefs = get_preferences(user_id)

        if category == "height":

            height = int(value)

            if height not in (144, 240, 360):
                raise ValueError("Resolución no válida")

            prefs["height"] = height

        elif category == "quality":

            if value not in QUALITY_OPTIONS:
                raise ValueError("Calidad no válida")

            prefs["quality"] = value

        else:
            return

        await event.answer(
            "Configuración actualizada."
        )

        await event.edit(
            settings_text(user_id),
            buttons=keyboard(user_id)
        )

    except MessageNotModifiedError:
        await event.answer(
            "Ya está seleccionada esa opción."
        )

    except Exception as exc:
        log.warning("Error en botón: %s", exc)

        await event.answer(
            "No se pudo cambiar la configuración.",
            alert=True
        )

# =========================================================
# RECEPCION Y ENCOLADO DE VIDEOS
# =========================================================

@client.on(events.NewMessage(incoming=True))
async def incoming_handler(event):

    if event.sender_id not in ALLOWED_USERS:
        return

    if not event.is_private:
        return

    message = event.message

    if not message:
        return

    update_message_cursor(message.id)

    if message.message and message.message.startswith("/"):
        return

    if not message.media:
        return

    if not is_video_message(message):
        await event.reply(
            "⚠️ Envía un archivo de video."
        )
        return

    input_size = message.file.size or 0
    input_mb = input_size / (1024 * 1024)

    if input_mb > MAX_INPUT_MB:
        await event.reply(
            f"⚠️ El video supera el límite de entrada "
            f"de {MAX_INPUT_MB} MB."
        )
        return

    job_id, inserted, status = add_job(message)

    if inserted:
        counts = get_queue_counts()

        await event.reply(
            f"📥 **Video añadido a la cola.**\n\n"
            f"🎬 Trabajo: **#{job_id}**\n"
            f"📁 {message.file.name or 'video'}\n"
            f"📦 Tamaño: **{input_mb:.1f} MB**\n"
            f"⏳ Videos esperando: **{counts['pending']}**\n\n"
            "Se procesará automáticamente cuando llegue su turno.",
            buttons=main_keyboard()
        )

        log.info(
            "Video añadido a la cola: #%s, %.1f MB",
            job_id,
            input_mb
        )

    else:
        await event.reply(
            f"ℹ️ Este video ya está registrado en la cola "
            f"(trabajo #{job_id}, estado: {status}).",
            buttons=main_keyboard()
        )

# =========================================================
# INICIO DEL BOT
# =========================================================

async def register_bot_commands():
    commands = [
        types.BotCommand(command="start", description="Iniciar el compresor"),
        types.BotCommand(command="ajustes", description="Cambiar resolución y calidad"),
        types.BotCommand(command="cola", description="Ver el estado de la cola"),
        types.BotCommand(command="diagnostico", description="Comprobar servidor y codificador"),
    ]
    try:
        await client(functions.bots.SetBotCommandsRequest(
            scope=types.BotCommandScopeDefault(),
            lang_code="",
            commands=commands
        ))
        log.info("Menú de comandos de Telegram actualizado.")
    except Exception as exc:
        log.warning("No se pudo actualizar el menú de comandos: %s", exc)

async def main():

    global worker_task

    init_database()

    log.info("Iniciando conexión MTProto...")

    await client.start(
        bot_token=BOT_TOKEN
    )

    await register_bot_commands()
    me = await client.get_me()

    log.info("Conectado como @%s", me.username)
    log.info("FFmpeg disponible: %s", bool(shutil.which(FFMPEG)))
    log.info("FFprobe disponible: %s", bool(shutil.which(FFPROBE)))

    await detect_video_encoder()
    log.info("Codificador de video seleccionado: %s", ACTIVE_ENCODER_LABEL)

    log.info("Usuario autorizado: %s", ALLOWED_USERS)
    log.info("Límite de entrada: %s MB", MAX_INPUT_MB)
    log.info("Límite de salida: %s MB", MAX_OUTPUT_MB)
    log.info(
        "Tiempo máximo sin avance: %s segundos",
        DOWNLOAD_INACTIVITY_TIMEOUT
    )

    # Recuperar videos enviados mientras el bot estaba desconectado.
    await scan_backlog()

    # Iniciar procesamiento secuencial.
    worker_task = asyncio.create_task(queue_worker())

    log.info("COLA PERSISTENTE ACTIVA")
    log.info("BOT ACTIVO MEDIANTE TELETHON")

    try:
        await client.run_until_disconnected()

    finally:
        if worker_task and not worker_task.done():
            worker_task.cancel()

            await asyncio.gather(
                worker_task,
                return_exceptions=True
            )

        await client.disconnect()

if __name__ == "__main__":

    try:
        asyncio.run(main())

    except KeyboardInterrupt:
        log.info("Bot detenido.")