import logging
import logging.handlers
import yaml
import os
import sys
import threading
import time
import socket
import struct
import json
from datetime import datetime, timedelta
import pyodbc
from typing import Dict, List, Tuple
import re

# Импорт монитора конфигурации
from config_monitor import ConfigMonitor

# Глобальные переменные
config = {}
config_monitor = None
workers = []
lock = threading.Lock()  # Блокировка для синхронизации изменения конфигурации


# === Настройка логирования ===
def setup_logging(config: Dict):
    log_dir = os.path.dirname(config['logging']['file'])
    if log_dir and not os.path.exists(log_dir):
        os.makedirs(log_dir)

    class ContextFormatter(logging.Formatter):
        def format(self, record):
            if hasattr(record, 'imei'):
                record.msg = f"[IMEI:{record.imei}] {record.msg}"
            if hasattr(record, 'server'):
                record.msg = f"[Сервер:{record.server}] {record.msg}"
            return super().format(record)

    formatter = ContextFormatter('%(asctime)s [%(levelname)s] %(message)s')

    rotation_interval = config['logging'].get('rotation_hours', 1)
    max_backups = config['logging'].get('max_backups', 7)

    # Удаляем старый обработчик, если он есть
    for handler in logging.root.handlers[:]:
        if isinstance(handler, logging.handlers.TimedRotatingFileHandler):
            handler.close()
            logging.root.removeHandler(handler)

    # Новый обработчик с ротацией
    file_handler = logging.handlers.TimedRotatingFileHandler(
        config['logging']['file'],
        when='H',
        interval=rotation_interval,
        backupCount=max_backups,
        encoding='utf-8'
    )
    file_handler.setFormatter(formatter)
    file_handler.suffix = "%d%m%y_%H%M"

    def cleanup_old_logs():
        log_dir = os.path.dirname(config['logging']['file'])
        log_basename = os.path.basename(config['logging']['file']).replace('.log', '')
        pattern = f"{log_basename}_*"
        files = []
        for f in os.listdir(log_dir):
            if f.startswith(log_basename) and f != os.path.basename(config['logging']['file']):
                full_path = os.path.join(log_dir, f)
                if os.path.isfile(full_path):
                    files.append((full_path, os.path.getmtime(full_path)))
        # Сортируем по времени модификации (старые — первыми)
        files.sort(key=lambda x: x[1])
        # Удаляем, пока не останется <= max_backups
        for full_path, _ in files[:-max_backups] if len(files) > max_backups else []:
            try:
                os.remove(full_path)
                logging.info(f"Удален старый лог: {full_path}", extra={'server': 'SYSTEM'})
            except Exception as e:
                logging.error(f"Не удалось удалить лог {full_path}: {e}", extra={'server': 'SYSTEM'})

    def namer(filename):
        return filename + "." + datetime.now().strftime("%d%m%y_%H%M")

    def rotator(source, dest):
        cleanup_old_logs()
        os.rename(source, dest)

    file_handler.namer = namer
    file_handler.rotator = rotator

    stream_handler = logging.StreamHandler()
    stream_handler.setFormatter(formatter)

    logging.basicConfig(
        level=getattr(logging, config['logging']['level']),
        handlers=[file_handler, stream_handler],
        force=True
    )


# === Расчёт CRC16 ===
def crc16(data: bytes) -> int:
    crc = 0xFFFF
    for b in data:
        crc ^= b
        for _ in range(8):
            if crc & 0x0001:
                crc = (crc >> 1) ^ 0xA001
            else:
                crc >>= 1
    return crc


# === Преобразование координат ===
def to_wialon_coord(deg: float) -> str:
    d = int(deg)
    m = (deg - d) * 60
    return f"{abs(d):02d}{m:07.4f}"


# === Клиент MSSQL ===
class MSSQLClient:
    def __init__(self, config: Dict):
        self.config = config
        conn_str = (
            f"DRIVER={{ODBC Driver 17 for SQL Server}};"
            f"SERVER={config['db']['server']},{config['db']['port']};"
            f"DATABASE={config['db']['database']};"
            f"UID={config['db']['username']};"
            f"PWD={config['db']['password']}"
        )
        try:
            self.conn = pyodbc.connect(conn_str)
            self.cursor = self.conn.cursor()
            logging.info("Подключение к MSSQL успешно установлено", extra={'server': 'SYSTEM'})
        except pyodbc.Error as err:
            logging.error(f"Ошибка подключения к MSSQL: {err.args[1]}", extra={'server': 'SYSTEM'})
            self.conn = None
            self.cursor = None
            raise

    def is_connected(self) -> bool:
        try:
            if self.conn:
                self.conn.cursor().execute("SELECT 1")
                return True
            return False
        except pyodbc.Error as err:
            logging.error(f"Потеряно соединение с MSSQL: {err.args[1]}", extra={'server': 'SYSTEM'})
            return False

    def get_latest_positions(self, imeis: List[str]) -> List[Dict]:
        if not self.cursor:
            logging.error("Курсор БД недоступен. Проверка соединения...", extra={'server': 'SYSTEM'})
            return []

        placeholders = ','.join('?' for _ in imeis)
        query = f"""
        SELECT
            d.uniqueid AS imei,
            p.devicetime AS date_time,
            p.latitude AS lat,
            p.longitude AS lon,
            p.speed AS speed,
            p.course AS course,
            p.altitude AS alt,
            JSON_VALUE(p.attributes, '$.sat') AS sats,
            JSON_VALUE(p.attributes, '$.hdop') AS hdop,
            JSON_VALUE(p.attributes, '$.inputs') AS inputs,
            JSON_VALUE(p.attributes, '$.outputs') AS outputs,
            JSON_VALUE(p.attributes, '$.adc') AS adc,
            JSON_VALUE(p.attributes, '$.ibutton') AS ibutton,
            p.attributes AS params
        FROM tc_devices d
        JOIN tc_positions p ON d.positionid = p.id
        WHERE d.uniqueid IN ({placeholders})
        """
        try:
            self.cursor.execute(query, imeis)
            rows = self.cursor.fetchall()


            result = []
            for row in rows:
                utc_offset = timedelta(hours=self.config.get('utc_offset', 0))
                utc_time = row.date_time - utc_offset


                result.append({
                    'imei': row.imei,
                    'date_time': utc_time,
                    'lat': row.lat,
                    'lon': row.lon,
                    'speed': row.speed or 0,
                    'course': row.course or 0,
                    'alt': row.alt or 0,
                    'sats': int(row.sats) if row.sats else 0,
                    'hdop': float(row.hdop) if row.hdop else 0.0,
                    'inputs': row.inputs or "",
                    'outputs': row.outputs or "",
                    'adc': row.adc or "",
                    'ibutton': row.ibutton or "",
                    'params': self._format_params_for_wialon(row.params) if row.params else ""
                })
            return result
        except pyodbc.Error as err:
            logging.error(f"Ошибка выполнения SQL-запроса: {err.args[1]}", extra={'server': 'SYSTEM'})
            return []

        try:
            data = json.loads(json_str)
            items = []
            for key, value in data.items():
                items.append(self._format_param(key, value))
            return ",".join(items)
        except (json.JSONDecodeError, TypeError):
            return ""

        """
        Формирует строку 'ключ:тип:значение' по протоколу Wialon IPS v.2.0.
        """
        # Преобразуем значение в строку
        if isinstance(value, bool):
            val_str = "1" if value else "0"
            param_type = "b"
        elif isinstance(value, (int, float)):
            if isinstance(value, float) and ("." in str(value) or "e" in str(value).lower()):
                val_str = str(value)
                param_type = "f"
            else:
                val_str = str(int(value))
                param_type = "i"
        else:
            val_str = str(value)
            # Проверяем, является ли строка числом
            if re.match(r"^-?\d+$", val_str):
                param_type = "i"
            elif re.match(r"^-?\d*\.\d+(e[+-]?\d+)?$", val_str, re.IGNORECASE):
                param_type = "f"
            else:
                param_type = "s"

        # Особые случаи: определяем тип по имени ключа
        key_lower = key.lower()
        if "speed" in key_lower or "velocity" in key_lower:
            param_type = "v"
        elif "odometer" in key_lower or "distance" in key_lower:
            param_type = "d"
        elif "power" in key_lower or "voltage" in key_lower or "battery" in key_lower:
            if param_type == "f" and 0 <= float(val_str) <= 100:
                param_type = "r"  # процент
            else:
                param_type = "p"
        elif "time" in key_lower or "timestamp" in key_lower:
            param_type = "t"
        elif re.match(r"\d{1,3}\.\d{1,3}\.\d{1,3}\.\d{1,3}", val_str):  # IP-адрес
            param_type = "s"

        return f"{key}:{param_type}:{val_str}"

        """
        Формирует строку 'ключ:тип:значение' по протоколу Wialon IPS v.2.0.
        """
        # Преобразуем значение в строку
        if isinstance(value, bool):
            val_str = "1" if value else "0"
            param_type = "b"
        elif isinstance(value, (int, float)):
            if isinstance(value, float) and ("." in str(value) or "e" in str(value).lower()):
                val_str = str(value)
                param_type = "f"
            else:
                val_str = str(int(value))
                param_type = "i"
        else:
            val_str = str(value)
            # Проверяем, является ли строка числом
            if re.match(r"^-?\d+$", val_str):
                param_type = "i"
            elif re.match(r"^-?\d*\.\d+(e[+-]?\d+)?$", val_str, re.IGNORECASE):
                param_type = "f"
            else:
                param_type = "s"

        # Особые случаи: определяем тип по имени ключа
        key_lower = key.lower()
        if "speed" in key_lower or "velocity" in key_lower:
            param_type = "v"
        elif "odometer" in key_lower or "distance" in key_lower:
            param_type = "d"
        elif "power" in key_lower or "voltage" in key_lower or "battery" in key_lower:
            if param_type == "f" and 0 <= float(val_str) <= 100:
                param_type = "r"  # процент
            else:
                param_type = "p"
        elif "time" in key_lower or "timestamp" in key_lower:
            param_type = "t"
        elif re.match(r"\d{1,3}\.\d{1,3}\.\d{1,3}\.\d{1,3}", val_str):  # IP-адрес
            param_type = "s"

        return f"{key}:{param_type}:{val_str}"

    def _determine_wialon_type(self, value) -> int:
        """Возвращает тип по протоколу Wialon IPS v.2.0: 1 (int), 2 (double), 3 (string)."""
        if isinstance(value, bool):
            return 1  # Wialon обычно передаёт true/false как 1/0 (целое)
        if isinstance(value, int):
            return 1
        if isinstance(value, float):
            return 2
        if isinstance(value, str):
            # Проверяем, является ли строка числом
            if re.match(r"^-?\d+$", value):
                return 1
            if re.match(r"^-?\d*\.\d+(e[+-]?\d+)?$", value, re.IGNORECASE):
                return 2
            return 3
        # Для прочих типов (None, списки и т.п.) — считаем строкой
        return 3

    def _format_params_for_wialon(self, json_str: str) -> str:
        try:
            data = json.loads(json_str)
            items = []
            for key, value in data.items():
                # Определяем тип
                wialon_type = self._determine_wialon_type(value)

                
                # Преобразуем значение в строку без кавычек и экспоненты (по возможности)
                if wialon_type == 1:
                    val_str = str(int(float(value)))  # для надёжности: 1.0 → 1
                elif wialon_type == 2:
                    # Стараемся избегать экспоненты, если число «обычное»
                    if isinstance(value, float) and "e" in str(value).lower():
                        val_str = f"{value:.6f}"  # фиксированная точка, 6 знаков
                    else:
                        val_str = str(float(value))
                else:  # тип 3 — строка
                    val_str = str(value)


                items.append(f"{key}:{wialon_type}:{val_str}")
            return ",".join(items)
        except (json.JSONDecodeError, TypeError):
            return ""

    def close(self):
        if self.conn is not None:
            try:
                self.conn.close()
                logging.info("Соединение с MSSQL закрыто", extra={'server': 'SYSTEM'})
            except pyodbc.ProgrammingError as e:
                logging.debug("Попытка закрыть уже закрытое соединение MSSQL", extra={'server': 'SYSTEM'})
            except Exception as e:
                logging.error(f"Ошибка при закрытии соединения MSSQL: {e}", extra={'server': 'SYSTEM'})
            finally:
                self.conn = None
                self.cursor = None


# === Отправитель в Wialon ===
class WialonSender:
    def __init__(self, server: Dict, imei: str, password: str, timeout: int):
        self.server = server
        self.address = server['address']
        self.port = server['port']
        self.imei = imei
        self.password = password
        self.timeout = timeout
        self.sock = None
        self.is_connected = False
        self.is_authorized = False

    def send_ping(self) -> bool:
        """Отправляет пинг-пакет типа P и ждёт ответ."""
        if not self.is_connected or not self.is_authorized:
            return False

        # Формируем пакет P
        packet = f"#P#{self.imei};0000\r\n"
        crc_bytes = packet.encode('ascii')[:-6]
        crc = crc16(crc_bytes)
        packet = packet.replace("0000", f"{crc:04X}")

        server_str = f"{self.address}:{self.port}"
        logging.log(
            logging.INFO,
            "Отправка пинга: %s", packet.strip(),
            extra={'imei': self.imei, 'server': server_str}
        )

        try:
            self.sock.send(packet.encode('ascii'))
            # Устанавливаем таймаут, взятый из конфигурации сервера
            self.sock.settimeout(self.timeout)
            response = self.sock.recv(1024).decode('ascii').strip()
            logging.log(
                logging.INFO,
                "Ответ на пинг: %s", response,
                extra={'imei': self.imei, 'server': server_str}
            )

            if response.startswith("#AP#"):
                logging.log(
                    logging.INFO,
                    "Пинг успешно получен от сервера",
                    extra={'imei': self.imei, 'server': server_str}
                )
                return True
            else:
                logging.log(
                    logging.WARNING,
                    "Некорректный ответ на пинг: %s", response,
                    extra={'imei': self.imei, 'server': server_str}
                )
                return False
        except socket.timeout:
            logging.log(
                logging.WARNING,
                "Таймаут при ожидании ответа на пинг",
                extra={'imei': self.imei, 'server': server_str}
            )
            return False
        except Exception as e:
            logging.log(
                logging.ERROR,
                "Ошибка при отправке пинга: %s", str(e),
                extra={'imei': self.imei, 'server': server_str}
            )
            self.is_connected = False
            self.is_authorized = False
            return False

    def connect(self) -> bool:
        try:
            self.sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            self.sock.settimeout(self.timeout)
            self.sock.connect((self.address, self.port))
            server_str = f"{self.address}:{self.port}"
            logging.log(
                logging.INFO,
                "Подключено к %s:%d", self.address, self.port,
                extra={'imei': self.imei, 'server': server_str}
            )
            self.is_connected = True
            self.is_authorized = False  # При новом подключении авторизация ещё не пройдена
            return True
        except Exception as e:
            server_str = f"{self.address}:{self.port}"
            logging.log(
                logging.ERROR,
                "Ошибка подключения: %s", str(e),
                extra={'imei': self.imei, 'server': server_str}
            )
            self.is_connected = False
            self.is_authorized = False
            return False

    def send_login(self) -> bool:
        if not self.is_connected:
            return False

        # Если уже авторизованы — не отправляем логин повторно
        if self.is_authorized:
            return True

        packet = f"#L#2.0;{self.imei};{self.password};0000\r\n"
        crc_bytes = packet.encode('ascii')[:-6]
        crc = crc16(crc_bytes)
        packet = packet.replace("0000", f"{crc:04X}")

        server_str = f"{self.address}:{self.port}"
        logging.log(
            logging.INFO,
            "Отправка логина: %s", packet.strip(),
            extra={'imei': self.imei, 'server': server_str}
        )

        try:
            self.sock.send(packet.encode('ascii'))
            response = self.sock.recv(1024).decode('ascii').strip()
            logging.log(
                logging.INFO,
                "Ответ сервера на логин: %s", response,
                extra={'imei': self.imei, 'server': server_str}
            )

            if response.startswith("#AL#1"):
                logging.log(
                    logging.INFO,
                    "Авторизация успешна",
                    extra={'imei': self.imei, 'server': server_str}
                )
                self.is_authorized = True  # Устанавливаем флаг авторизации
                return True
            else:
                logging.log(
                    logging.WARNING,
                    "Авторизация не пройдена (ответ: %s)", response,
                    extra={'imei': self.imei, 'server': server_str}
                )
                self.is_authorized = False
                return False
        except Exception as e:
            logging.log(
                logging.ERROR,
                "Ошибка отправки логина: %s", str(e),
                extra={'imei': self.imei, 'server': server_str}
            )
            self.is_connected = False
            self.is_authorized = False
            return False

    def send_data(self, data: Dict, packet_type: str) -> bool:
        if not self.is_connected or not self.is_authorized:
            server_str = f"{self.address}:{self.port}"
            logging.log(
                logging.WARNING,
                "Нет активной сессии. Попытка переподключения...",
                extra={'imei': self.imei, 'server': server_str}
            )
            if not self.connect() or not self.send_login():
                return False

        # Теперь соединение установлено и авторизовано — отправляем данные
        dt = data['date_time']
        date_str = dt.strftime("%d%m%y")
        time_str = dt.strftime("%H%M%S")

        lat_direction = "N" if data["lat"] >= 0 else "S"
        lon_direction = "E" if data["lon"] >= 0 else "W"

        lat_str = to_wialon_coord(abs(data['lat']))
        lon_str = to_wialon_coord(abs(data['lon']))

        inputs = data.get('inputs') or "NA"
        outputs = data.get('outputs') or "NA"
        adc = data.get('adc') or "NA"
        ibutton = data.get('ibutton') or "NA"
        params = data.get('params') or "NA"

        if packet_type == "SD":
            packet = (
                f"#SD#{date_str};{time_str};"
                f"{lat_str};{lat_direction};{lon_str};{lon_direction};"
                f"{data['speed']};{data['course']};"
                f"{data['alt']};{data['sats']};0000\r\n"
            )
        else:
            packet = (
                f"#D#{date_str};{time_str};"
                f"{lat_str};{lat_direction};{lon_str};{lon_direction};"
                f"{data['speed']};{data['course']};"
                f"{data['alt']};{data['sats']};"
                f"{data.get('hdop', 'NA')};{inputs};{outputs};"
                f"{adc};{ibutton};{params};0000\r\n"
            )

        crc_bytes = packet.encode('ascii')[:-6]
        crc = crc16(crc_bytes)
        packet = packet.replace("0000", f"{crc:04X}")

        server_str = f"{self.address}:{self.port}"
        logging.log(
            logging.INFO,
            "Отправка данных: %s", packet.strip(),
            extra={'imei': self.imei, 'server': server_str}
        )

        try:
            self.sock.send(packet.encode('ascii'))
            try:
                response = self.sock.recv(1024).decode('ascii').strip()
                logging.log(
                    logging.INFO,
                    "Ответ сервера на данные: %s", response,
                    extra={'imei': self.imei, 'server': server_str}
                )

                if (response.startswith("#A#") or
                    response.startswith("#AL#") or
                    response.startswith("#AD#")):
                    logging.log(
                        logging.INFO,
                        "Данные успешно приняты сервером",
                        extra={'imei': self.imei, 'server': server_str}
                    )
                    return True
                else:
                    logging.log(
                        logging.ERROR,
                        f"Ошибка обработки данных сервером: {response}",
                        extra={'imei': self.imei, 'server': str(server)}
                    )
                    return False
            except socket.timeout:
                logging.log(
                    logging.WARNING,
                    "Таймаут при ожидании ответа на данные",
                    extra={'imei': self.imei, 'server': server_str}
                )
                return False
        except Exception as e:
            logging.log(
                logging.ERROR,
                "Ошибка отправки данных: %s", str(e),
                extra={'imei': self.imei, 'server': server_str}
            )
            self.is_connected = False
            self.is_authorized = False  # Сбрасываем авторизацию при ошибке
            return False

    def close(self):
        if self.sock:
            try:
                self.sock.close()
                logging.info("Соединение с Wialon закрыто", extra={'imei': self.imei})
            except Exception as e:
                logging.error(f"Ошибка при закрытии соединения: {e}", extra={'imei': self.imei})
            self.sock = None
        self.is_connected = False
        self.is_authorized = False  # При закрытии — сессия недействительна

# === Рабочий поток для устройства ===
class DeviceWorker(threading.Thread):

    def __init__(self, config: Dict, device: Dict, server_config: Dict):
        # Явно вызываем родительский конструктор без аргументов
        super().__init__()
        
        self.config = config
        self.device = device
        self.server_config = server_config
        self._stop_event = threading.Event()
        self.mssql_client = None
        self.sender = None

        # Определяем IMEI для отправки
        full_imei = device['imei']
        short_len = server_config.get('short_imei_length')
        if server_config.get('use_short_imei') and short_len is not None:
            self.imei = full_imei[-short_len:]
            logging.info(
                f"Для сервера {server_config['address']}:{server_config['port']} "
                f"используется укороченный IMEI: {self.imei} (из {full_imei})",
                extra={'imei': full_imei, 'server': f"{server_config['address']}:{server_config['port']}"}
            )
        else:
            self.imei = full_imei
            logging.info(
                f"Для сервера {server_config['address']}:{server_config['port']} "
                f"используется полный IMEI: {self.imei}",
                extra={'imei': self.imei, 'server': f"{server_config['address']}:{server_config['port']}"}
            )

        self.password = device['password']
        self.timeout = server_config.get('timeout', device.get('timeout', 10))

    def stop(self):
        """Метод для корректного завершения потока."""
        self._stop_event.set()

    def run(self):
        server_str = f"{self.server_config['address']}:{self.server_config['port']}"
        ping_interval = self.server_config.get('ping_interval', 0)
        last_ping_time = 0

        logging.log(
            logging.INFO,
            "Запуск потока для IMEI %s → сервер %s", self.imei, server_str,
            extra={'imei': self.imei, 'server': server_str}
        )

        while not self._stop_event.is_set():
            try:
                # Переподключение к БД при необходимости
                if not self.mssql_client or not self.mssql_client.is_connected():
                    try:
                        logging.info("Попытка переподключения к MSSQL...", extra={'imei': self.imei, 'server': server_str})
                        self.mssql_client = MSSQLClient(self.config)
                    except Exception as e:
                        logging.error(
                            f"Не удалось подключиться к MSSQL: {e}",
                            extra={'imei': self.imei, 'server': server_str}
                        )
                        time.sleep(10)
                        continue

                # Инициализация отправителя (если ещё нет)
                if not self.sender:
                    self.sender = WialonSender(
                        self.server_config,
                        self.imei,
                        self.password,
                        self.timeout
                    )

                # Подключение и авторизация (если сессия не активна)
                if not self.sender.is_connected or not self.sender.is_authorized:
                    if not self.sender.connect() or not self.sender.send_login():
                        time.sleep(5)
                        continue

                logging.log(
                    logging.INFO,
                    "Сессия активна для IMEI %s", self.imei,
                    extra={'imei': self.imei, 'server': server_str}
                )

                # Отправка пинга, если интервал задан и прошло достаточно времени
                current_time = time.time()
                if ping_interval > 0 and (current_time - last_ping_time) >= ping_interval:
                    if self.sender.send_ping():
                        last_ping_time = current_time
                    else:
                        # Если пинг не прошёл — считаем, что сессия нарушена
                        logging.log(
                            logging.WARNING,
                            "Пинг не прошёл, будем переподключаться",
                            extra={'imei': self.imei, 'server': server_str}
                        )
                        self.sender.close()
                        time.sleep(5)
                        continue

                # Получение данных из БД
                positions = self.mssql_client.get_latest_positions([self.device['imei']])
                if not positions:
                    logging.log(
                        logging.WARNING,
                        "Нет данных для отправки",
                        extra={'imei': self.imei, 'server': server_str}
                    )
                    time.sleep(self.config.get('poll_interval', 30))
                    continue

                # Отправка данных
                packet_type = self.config.get('packet_type', 'D')
                for pos in positions:
                    if self.sender.send_data(pos, packet_type):
                        logging.log(
                            logging.INFO,
                            "Данные успешно отправлены",
                            extra={'imei': self.imei, 'server': server_str}
                        )
                    else:
                        logging.log(
                            logging.ERROR,
                            "Ошибка отправки данных",
                            extra={'imei': self.imei, 'server': server_str}
                        )
                        break  # Выход из цикла отправки, переход к переподключению

                time.sleep(self.config.get('poll_interval', 30))

            except Exception as e:
                logging.log(
                    logging.ERROR,
                    "Неожиданная ошибка в рабочем потоке: %s", str(e),
                    extra={'imei': self.imei, 'server': server_str}
                )
                # Сброс клиентов для повторной попытки подключения
                self.mssql_client = None
                if self.sender:
                    self.sender.close()
                    self.sender = None
                time.sleep(10)

        # Завершение работы потока
        if self.mssql_client:
            self.mssql_client.close()
        if self.sender:
            self.sender.close()
        logging.log(
            logging.INFO,
            "Поток для IMEI %s завершён", self.imei,
            extra={'imei': self.imei, 'server': server_str}
        )


# === Перезагрузка конфигурации ===
def reload_config(new_config: Dict):
    global config, workers
    lock.acquire()
    try:
        config.clear()
        config.update(new_config)
        setup_logging(config)

        # Останавливаем все текущие потоки
        for worker in workers:
            worker.stop()  # Вызываем наш метод stop()
            worker.join(timeout=5)  # Ждём завершения до 5 секунд

        workers.clear()

        # Создаём новые потоки с обновлённой конфигурацией
        for device in config['devices']:
            for server in device['servers']:
                worker = DeviceWorker(config, device, server)
                workers.append(worker)
                worker.start()

        logging.info("Конфигурация успешно обновлена и рабочие потоки перезапущены", extra={'server': 'SYSTEM'})
    finally:
        lock.release()


# === Основная функция ===
def main():
    global config, config_monitor, workers

    config_path = 'config.yaml'

    # Загрузка начальной конфигурации
    try:
        with open(config_path, 'r', encoding='utf-8') as f:
            config = yaml.safe_load(f)
    except Exception as e:
        logging.error(f"Ошибка загрузки конфигурации: {e}", extra={'server': 'SYSTEM'})
        sys.exit(1)

    # Настройка логирования
    setup_logging(config)
    logging.info("Запуск системы передачи данных Wialon IPS", extra={'server': 'SYSTEM'})

    # Создание рабочих потоков
    workers = []
    for device in config['devices']:
        for server in device['servers']:
            worker = DeviceWorker(config, device, server)
            workers.append(worker)
            worker.start()

    # Запуск монитора конфигурации
    config_monitor = ConfigMonitor(
        config_path=config_path,
        reload_callback=reload_config,
        check_interval=10  # проверять каждые 10 секунд
    )
    config_monitor.start()

    # Основной цикл (для контроля)
    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        logging.info("Получен сигнал завершения работы", extra={'server': 'SYSTEM'})
        config_monitor.stop()
        # Даем потокам 5 секунд на завершение
        for t in workers:
            t.stop()
            t.join(timeout=5)
        logging.info("Все потоки завершены. Программа остановлена", extra={'server': 'SYSTEM'})


if __name__ == '__main__':
    main()