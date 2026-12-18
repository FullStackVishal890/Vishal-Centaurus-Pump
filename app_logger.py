import ctypes
import logging
import os
import sys
import threading
from logging.handlers import RotatingFileHandler

LOG_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "logs")
APP_LOG_FILE = os.path.join(LOG_DIR, "centaurus_pump.log")
ERROR_LOG_FILE = os.path.join(LOG_DIR, "centaurus_pump_error.log")
DB_LOG_FILE = os.path.join(LOG_DIR, "centaurus_db.log")

LOG_FORMAT = "%(asctime)s | %(levelname)-8s | %(name)s | %(funcName)s:%(lineno)d | %(message)s"
DATE_FORMAT = "%Y-%m-%d %H:%M:%S"
CONSOLE_FORMAT = "[%(asctime)s] %(levelname)-7s | %(message)s"
CONSOLE_DATE_FORMAT = "%H:%M:%S"

ANSI_GREEN = "\033[32m"
ANSI_YELLOW = "\033[33m"
ANSI_RED = "\033[31m"
ANSI_RESET = "\033[0m"

_logging_initialized = False
_init_lock = threading.Lock()
_vt_enabled = False


def _enable_windows_vt_mode():
    """Safely enable ANSI virtual terminal processing on Windows consoles."""
    global _vt_enabled
    if _vt_enabled or os.name != "nt":
        _vt_enabled = True
        return True
    try:
        kernel32 = ctypes.windll.kernel32
        handle = kernel32.GetStdHandle(-11)  # STD_OUTPUT_HANDLE
        if handle and handle != -1:
            mode = ctypes.c_uint32()
            if kernel32.GetConsoleMode(handle, ctypes.byref(mode)):
                if kernel32.SetConsoleMode(handle, mode.value | 0x0004):
                    _vt_enabled = True
                    return True
    except Exception:
        pass
    try:
        import colorama
        colorama.just_fix_windows_console()
        _vt_enabled = True
        return True
    except Exception:
        pass
    try:
        os.system("")
        _vt_enabled = True
        return True
    except Exception:
        return False


class ColorConsoleFormatter(logging.Formatter):
    """Console-only formatter applying GREEN/YELLOW/RED ANSI status colours.

    GREEN  = success (PLC/MQTT/MySQL connected, SQLite ready, sync OK, Telegram sent)
    YELLOW = warning / retrying (MQTT retry, DB retry, publish skipped)
    RED    = error / failure (PLC unavailable, sync failed, watchdog restart)
    """

    _SUCCESS_KEYWORDS = (
        "connected",
        "ready",
        "saved",
        "pushed",
        "synced",
        "sent",
        "restored",
        "initialized",
        "succeeded",
    )

    def format(self, record):
        text = super().format(record)
        color = getattr(record, "status_color", None)
        if color == "green":
            return f"{ANSI_GREEN}{text}{ANSI_RESET}"
        if color == "yellow":
            return f"{ANSI_YELLOW}{text}{ANSI_RESET}"
        if color == "red":
            return f"{ANSI_RED}{text}{ANSI_RESET}"

        if record.levelno >= logging.ERROR:
            return f"{ANSI_RED}{text}{ANSI_RESET}"
        if record.levelno >= logging.WARNING:
            return f"{ANSI_YELLOW}{text}{ANSI_RESET}"
        if record.levelno == logging.INFO:
            msg_lower = record.getMessage().lower()
            if any(kw in msg_lower for kw in self._SUCCESS_KEYWORDS) and "disconnected" not in msg_lower and "failed" not in msg_lower:
                return f"{ANSI_GREEN}{text}{ANSI_RESET}"
        return text


class SafeStreamHandler(logging.StreamHandler):
    """StreamHandler that safely handles Unicode characters on Windows consoles."""

    def emit(self, record):
        try:
            msg = self.format(record)
            stream = self.stream
            try:
                stream.write(msg + self.terminator)
            except UnicodeEncodeError:
                encoding = getattr(stream, "encoding", None) or "utf-8"
                safe_msg = msg.encode(encoding, errors="replace").decode(encoding, errors="replace")
                stream.write(safe_msg + self.terminator)
            self.flush()
        except Exception:
            self.handleError(record)


def setup_logging(level=logging.INFO):
    """Configure root logging with rotating app/error log files and safe console output."""
    global _logging_initialized
    with _init_lock:
        if _logging_initialized:
            return

        os.makedirs(LOG_DIR, exist_ok=True)

        root_logger = logging.getLogger()
        root_logger.setLevel(level)

        # Suppress noisy INFO logs from mysql.connector
        logging.getLogger("mysql.connector").setLevel(logging.WARNING)
        logging.getLogger("mysql").setLevel(logging.WARNING)

        # Avoid duplicate handlers if called more than once
        if not root_logger.handlers:
            plain_formatter = logging.Formatter(LOG_FORMAT, datefmt=DATE_FORMAT)
            _enable_windows_vt_mode()
            console_formatter = ColorConsoleFormatter(CONSOLE_FORMAT, datefmt=CONSOLE_DATE_FORMAT)

            # Main rotating log file (plain text, 5 MB x 5 backups)
            app_handler = RotatingFileHandler(
                APP_LOG_FILE,
                maxBytes=5 * 1024 * 1024,  # 5 MB
                backupCount=5,
                encoding="utf-8",
            )
            app_handler.setLevel(level)
            app_handler.setFormatter(plain_formatter)
            root_logger.addHandler(app_handler)

            # Dedicated error rotating log file (plain text, 5 MB x 5 backups)
            error_handler = RotatingFileHandler(
                ERROR_LOG_FILE,
                maxBytes=5 * 1024 * 1024,  # 5 MB
                backupCount=5,
                encoding="utf-8",
            )
            error_handler.setLevel(logging.ERROR)
            error_handler.setFormatter(plain_formatter)
            root_logger.addHandler(error_handler)

            # Console handler with ANSI colour formatting
            console_handler = SafeStreamHandler(sys.stdout)
            console_handler.setLevel(level)
            console_handler.setFormatter(console_formatter)
            root_logger.addHandler(console_handler)

            # Dedicated rotating database & cloud sync log file (plain text, 5 MB x 5 backups)
            db_logger = logging.getLogger("database")
            if not db_logger.handlers:
                db_handler = RotatingFileHandler(
                    DB_LOG_FILE,
                    maxBytes=5 * 1024 * 1024,  # 5 MB
                    backupCount=5,
                    encoding="utf-8",
                )
                db_handler.setLevel(level)
                db_handler.setFormatter(plain_formatter)
                db_logger.addHandler(db_handler)

        _install_exception_hooks()
        _logging_initialized = True


def _install_exception_hooks():
    """Log any uncaught main-thread or background-thread exceptions."""
    hook_logger = logging.getLogger("uncaught")

    def handle_exception(exc_type, exc_value, exc_traceback):
        if issubclass(exc_type, KeyboardInterrupt):
            sys.__excepthook__(exc_type, exc_value, exc_traceback)
            return
        hook_logger.critical("Uncaught exception", exc_info=(exc_type, exc_value, exc_traceback))

    def handle_thread_exception(args):
        if issubclass(args.exc_type, KeyboardInterrupt):
            return
        thread_name = args.thread.name if args.thread else "unknown"
        hook_logger.critical(
            f"Uncaught exception in thread '{thread_name}'",
            exc_info=(args.exc_type, args.exc_value, args.exc_traceback),
        )

    sys.excepthook = handle_exception
    threading.excepthook = handle_thread_exception


def get_logger(name):
    """Initialize logging if needed and return a named logger."""
    setup_logging()
    return logging.getLogger(name)


def flush_logs():
    """Flush all active log handlers."""
    for handler in list(logging.getLogger().handlers) + list(logging.getLogger("database").handlers):
        try:
            handler.flush()
        except Exception:
            pass
