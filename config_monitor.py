import logging
import os
import time
import threading
import yaml

class ConfigMonitor:
    def __init__(self, config_path: str, reload_callback, check_interval: int = 10):
        self.config_path = config_path
        self.reload_callback = reload_callback
        self.check_interval = check_interval
        self._thread = None
        self._stop_event = threading.Event()


    def _monitor(self):
        last_mtime = None
        while not self._stop_event.is_set():
            try:
                current_mtime = os.path.getmtime(self.config_path)
                if last_mtime is not None and current_mtime > last_mtime:
                    logging.info(f"Обнаружено изменение конфигурации: {self.config_path}")
                    with open(self.config_path, 'r', encoding='utf-8') as f:
                        new_config = yaml.safe_load(f)
                    self.reload_callback(new_config)
                last_mtime = current_mtime
            except Exception as e:
                logging.error(f"Ошибка при мониторинге конфигурации: {e}")
            time.sleep(self.check_interval)

    def start(self):
        self._thread = threading.Thread(target=self._monitor, daemon=True)
        self._thread.start()


    def stop(self):
        self._stop_event.set()
        if self._thread:
            self._thread.join()
