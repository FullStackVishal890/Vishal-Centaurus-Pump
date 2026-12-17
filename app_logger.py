import logging
import os
import sys
import threading
from logging.handlers import RotatingFileHandler

LOG_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "logs")
APP_LOG_FILE = os.path.join(LOG_DIR, "centaurus_pump.log")
ERROR_LOG_FILE = os.path.join(LOG_DIR, "centaurus_pump_error.log")

LOG_FORMAT = "%(asctime)s | %(levelname)-8s | %(name)s | %(funcName)s:%(lineno)d | %(message)s"
DATE_FORMAT = "%Y-%m-%d %H:%M:%S"

_logging_initialized = False
_init_lock = threading.Lock()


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

        # Avoid duplicate handlers if called more than once
        if not root_logger.handlers:
            formatter = logging.Formatter(LOG_FORMAT, datefmt=DATE_FORMAT)

            # Main rotating log file (all INFO+ logs)
            app_handler = RotatingFileHandler(
                APP_LOG_FILE,
                maxBytes=10 * 1024 * 1024,  # 10 MB
                backupCount=15,
                encoding="utf-8",
            )
            app_handler.setLevel(level)
            app_handler.setFormatter(formatter)
            root_logger.addHandler(app_handler)

            # Dedicated error rotating log file (ERROR+ logs)
            error_handler = RotatingFileHandler(
                ERROR_LOG_FILE,
                maxBytes=10 * 1024 * 1024,  # 10 MB
                backupCount=15,
                encoding="utf-8",
            )
            error_handler.setLevel(logging.ERROR)
            error_handler.setFormatter(formatter)
            root_logger.addHandler(error_handler)

            # Console handler
            console_handler = SafeStreamHandler(sys.stdout)
            console_handler.setLevel(level)
            console_handler.setFormatter(formatter)
            root_logger.addHandler(console_handler)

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
    for handler in logging.getLogger().handlers:
        try:
            handler.flush()
        except Exception:
            pass
