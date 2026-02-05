import threading
from datetime import datetime
from typing import Dict, List, Any
import logging



class DeviceBuffer:
    """Буфер данных для одного устройства (IMEI)."""

    def __init__(self, imei: str):
        self.imei = imei
        self._data: List[Dict[str, Any]] = []
        self._lock = threading.Lock()

    def push(self, record: Dict[str, Any]):
        """Добавить запись в буфер."""
        with self._lock:
            self._data.append(record)
            logging.debug(f"[Буфер:{self.imei}] Добавлена запись: {record['timestamp']}")

    def pop_all(self) -> List[Dict[str, Any]]:
        """Забрать все данные и очистить буфер."""
        with self._lock:
            data = self._data.copy()
            self._data.clear()
            logging.info(f"[Буфер:{self.imei}] Извлечено {len(data)} записей для отправки.")
            return data

    def is_empty(self) -> bool:
        """Проверить, пуст ли буфер."""
        with self._lock:
            return len(self._data) == 0

    def size(self) -> int:
        """Количество записей в буфере."""
        with self._lock:
            return len(self._data)



class BufferManager:
    """Менеджер буферов для всех устройств."""

    def __init__(self, config: Dict[str, Any]):
        self.config = config
        self.buffers: Dict[str, DeviceBuffer] = {}
        self._lock = threading.Lock()
        self.interval = config.get('buffer_send_interval', 60)  # сек
        logging.info(f"BufferManager запущен. Интервал отправки из буфера: {self.interval} сек.")

    def get_buffer(self, imei: str) -> DeviceBuffer:
        """Получить буфер для IMEI (создать, если нет)."""
        with self._lock:
            if imei not in self.buffers:
                self.buffers[imei] = DeviceBuffer(imei)
                logging.info(f"Создан буфер для IMEI {imei}.")
            return self.buffers[imei]

    def add_failed_data(self, imei: str, record: Dict[str, Any]):
        """Добавить данные в буфер при неудачной отправке."""
        buffer = self.get_buffer(imei)
        buffer.push(record)

    def get_and_clear(self, imei: str) -> List[Dict[str, Any]]:
        """Получить и очистить буфер для IMEI."""
        buffer = self.get_buffer(imei)
        return buffer.pop_all()

    def is_empty(self, imei: str) -> bool:
        """Проверить, пуст ли буфер для IMEI."""
        buffer = self.get_buffer(imei)
        return buffer.is_empty()

    def total_size(self) -> int:
        """Общее количество записей во всех буферах."""
        with self._lock:
            return sum(buf.size() for buf in self.buffers.values())
