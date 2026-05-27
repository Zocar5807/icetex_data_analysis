"""
kafka/consumer_metrics.py
=========================
Consumidor de métricas en tiempo real para Apache Kafka.

Esta herramientita se suscribe al tópico 'icetex-metrics' y muestra
las métricas en tiempo real en la consola con formato bonito.

Funcionalidades:
- Visualización en tiempo real de métricas de negocio
- Agregación de estadísticas por tipo de métrica
- Sistema simple de alertas basado en umbrales
- Persistencia opcional a archivo para análisis histórico

ICETEX - Dirección de Analítica y Gestión de Datos
"""

from __future__ import annotations

import io
import json
import logging
import os
import signal
import sys
import time
from collections import defaultdict
from datetime import datetime
from typing import Any

from colorama import Fore, Style, init
from kafka import KafkaConsumer
from kafka.errors import KafkaError, NoBrokersAvailable

# Configurar stdout con UTF-8 para compatibilidad en Windows
if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")

# Inicializar colorama para colores en consola
init(autoreset=True, convert=True)

# ─── Configuracionsita de logging ───────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(name)s | %(levelname)s | %(message)s",
    handlers=[
        logging.StreamHandler(sys.stdout),
    ],
)
log = logging.getLogger(__name__)

# ─── Configuracionsita de Kafka ─────────────────────────────────────────────
KAFKA_BOOTSTRAP_SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC = os.environ.get("KAFKA_TOPIC", "icetex-metrics")
KAFKA_CONSUMER_GROUP = os.environ.get("KAFKA_CONSUMER_GROUP", "icetex-metrics-consumer")

# ─── Configuracionsita de salida ────────────────────────────────────────────
OUTPUT_FILE = os.environ.get("METRICS_OUTPUT_FILE", "kafka/metrics_stream.log")
SHOW_COLORS = os.environ.get("SHOW_COLORS", "true").lower() == "true"


class MetricsConsumer:
    """
    Consumidorcito de métricas ICETEX.
    
    Se encarga de:
    1. Suscribirse al tópico de Kafka
    2. Recibir mensajes en tiempo real
    3. Mostrar en consola con formato agradable
    4. Agregar estadísticas
    5. Opcionalmente: guardar a archivo
    """
    
    def __init__(self) -> None:
        self.consumer: KafkaConsumer | None = None
        self.running = False
        self.stats = {
            "total_messages": 0,
            "metrics_by_type": defaultdict(int),
            "start_time": None,
            "last_message_time": None,
        }
        self.buffer: list[dict] = []  # Últimas N métricas para display
        self.buffer_size = 20
        
        # Setup signal handlers
        signal.signal(signal.SIGINT, self._signal_handler)
        signal.signal(signal.SIGTERM, self._signal_handler)
    
    def _signal_handler(self, signum: int, frame: Any) -> None:
        """Handlersito de señales."""
        log.info("Señal de terminación recibida. Cerrando consumidor...")
        self.running = False
    
    def _connect_kafka(self) -> bool:
        """
        Conecta al broker de Kafka y se suscribe al tópico.
        
        Returns:
            True si conecta exitosamente, False otherwise.
        """
        try:
            log.info("Conectando a Kafka en: %s", KAFKA_BOOTSTRAP_SERVERS)
            log.info("Tópico: %s | Grupo: %s", KAFKA_TOPIC, KAFKA_CONSUMER_GROUP)
            
            self.consumer = KafkaConsumer(
                KAFKA_TOPIC,
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                group_id=KAFKA_CONSUMER_GROUP,
                auto_offset_reset="latest",  # Solo mensajes nuevos
                enable_auto_commit=True,
                auto_commit_interval_ms=5000,
                value_deserializer=lambda v: json.loads(v.decode("utf-8")),
                key_deserializer=lambda k: k.decode("utf-8") if k else None,
                consumer_timeout_ms=1000,  # Timeout para polls
                heartbeat_interval_ms=3000,
                session_timeout_ms=10000,
            )
            
            log.info("Conexión exitosa! Esperando métricas...")
            return True
            
        except NoBrokersAvailable:
            log.error("No se pudo conectar a Kafka. ¿Está el broker corriendo?")
            return False
        except Exception as exc:
            log.error("Error conectando a Kafka: %s", exc)
            return False
    
    def _format_metric(self, metric: dict) -> str:
        """
        Formatea una métrica para display en consola con colores.
        
        Args:
            metric: Diccionario con la métrica recibida.
            
        Returns:
            String formateado con colores.
        """
        if not SHOW_COLORS:
            return json.dumps(metric, indent=2, ensure_ascii=False)
        
        name = metric.get("metric_name", "unknown")
        value = metric.get("value", 0)
        unit = metric.get("unit", "")
        window = metric.get("window", "")
        dimensions = metric.get("dimensions", {})
        timestamp = metric.get("timestamp", "")
        
        # Color según tipo de métrica
        if "beneficiarios" in name.lower():
            color = Fore.CYAN
            icon = "[VOL]"
        elif "pib" in name.lower():
            color = Fore.GREEN
            icon = "[MAC]"
        elif "densidad" in name.lower():
            color = Fore.MAGENTA
            icon = "[EFI]"
        elif "variacion" in name.lower() or "yoy" in name.lower():
            color = Fore.YELLOW
            icon = "[YOY]"
        elif "participacion" in name.lower():
            color = Fore.BLUE
            icon = "[PCT]"
        else:
            color = Fore.WHITE
            icon = "[MTR]"
        
        # Formatear valor
        if isinstance(value, float):
            if abs(value) >= 1000000:
                value_str = f"{value:,.2f}"
            elif abs(value) >= 1:
                value_str = f"{value:.2f}"
            else:
                value_str = f"{value:.4f}"
        else:
            value_str = str(value)
        
        # Extraer dimensiones relevantes
        dims_str = ""
        if dimensions:
            dim_parts = []
            for k, v in dimensions.items():
                if k not in ["descripcion", "scope"] and v:
                    dim_parts.append(f"{k}={v}")
            if dim_parts:
                dims_str = f" ({', '.join(dim_parts)})"
        
        # Construir línea formateada
        line = (
            f"{icon} {color}{name}{Style.RESET_ALL}"
            f" = {Fore.WHITE}{value_str}{Style.RESET_ALL}"
            f" {Fore.LIGHTBLACK_EX}{unit}{Style.RESET_ALL}"
            f"{Fore.LIGHTBLACK_EX}{dims_str}{Style.RESET_ALL}"
        )
        
        return line
    
    def _print_header(self) -> None:
        """Imprime encabezado bonito."""
        print("\n" + "=" * 80)
        print(f"{Fore.CYAN}{Style.BRIGHT}  ICETEX METRICS STREAMING - MONITOR EN TIEMPO REAL{Style.RESET_ALL}")
        print("=" * 80)
        print(f"  {Fore.LIGHTBLACK_EX}Topico: {KAFKA_TOPIC}{Style.RESET_ALL}")
        print(f"  {Fore.LIGHTBLACK_EX}Grupo: {KAFKA_CONSUMER_GROUP}{Style.RESET_ALL}")
        print(f"  {Fore.LIGHTBLACK_EX}Servidor: {KAFKA_BOOTSTRAP_SERVERS}{Style.RESET_ALL}")
        print("=" * 80)
        print(f"\n  {Fore.YELLOW}Esperando metricas... (Presiona Ctrl+C para salir)\n{Style.RESET_ALL}")
    
    def _print_stats(self) -> None:
        """Imprime estadísticas acumuladas."""
        if self.stats["total_messages"] == 0:
            return
        
        elapsed = 0
        if self.stats["start_time"]:
            elapsed = (datetime.now() - self.stats["start_time"]).total_seconds()
        
        print(f"\n{Fore.LIGHTBLACK_EX}{'─' * 80}{Style.RESET_ALL}")
        print(f"{Fore.CYAN}📊 ESTADÍSTICAS:{Style.RESET_ALL}")
        print(f"  Total mensajes recibidos: {Fore.WHITE}{self.stats['total_messages']}{Style.RESET_ALL}")
        if elapsed > 0:
            rate = self.stats["total_messages"] / elapsed
            print(f"  Rate: {Fore.WHITE}{rate:.2f}{Style.RESET_ALL} msg/seg")
        
        print(f"\n  {Fore.CYAN}Por tipo de metrica:{Style.RESET_ALL}")
        for metric_type, count in sorted(self.stats["metrics_by_type"].items(), key=lambda x: -x[1]):
            bar = "█" * min(count, 20)
            print(f"    {metric_type:40s} {Fore.GREEN}{bar}{Style.RESET_ALL} {count}")
        
        print(f"{Fore.LIGHTBLACK_EX}{'─' * 80}{Style.RESET_ALL}\n")
    
    def _save_to_file(self, metric: dict) -> None:
        """Guarda métrica a archivo de log."""
        try:
            with open(OUTPUT_FILE, "a", encoding="utf-8") as f:
                f.write(json.dumps(metric, ensure_ascii=False) + "\n")
        except Exception as exc:
            log.debug("No se pudo guardar a archivo: %s", exc)
    
    def _check_alerts(self, metric: dict) -> list[str]:
        """
        Chequea condiciones de alerta simples.
        
        Returns:
            Lista de mensajes de alerta (vacía si no hay alertas).
        """
        alerts = []
        name = metric.get("metric_name", "")
        value = metric.get("value", 0)
        
        # Alerta 1: Variación YoY negativa mayor a 10%
        if "variacion_yoy" in name and value < -10:
            alerts.append(f"[ALERTA] Caida significativa ({value:.1f}%) en {name}")
        
        # Alerta 2: Densidad de crédito muy baja (menor a 10)
        if "densidad_credito" in name and value < 10:
            alerts.append(f"[ALERTA] Baja densidad de credito ({value:.2f}) en {name}")
        
        # Alerta 3: Participación sector privado muy alta (mayor a 95%)
        if "participacion_sector_privado" in name and value > 95:
            alerts.append(f"[INFO] Alta concentracion en sector privado ({value:.1f}%)")
        
        return alerts
    
    def run(self) -> None:
        """
        Buclecito principal del consumidor.
        
        Lee métricas de Kafka y las muestra en tiempo real.
        """
        self._print_header()
        
        if not self._connect_kafka():
            log.error("No se pudo conectar a Kafka. Saliendo...")
            sys.exit(1)
        
        self.running = True
        self.stats["start_time"] = datetime.now()
        
        print(f"{Fore.GREEN}[OK] Conectado! Recibiendo metricas en tiempo real...\n{Style.RESET_ALL}")
        
        while self.running:
            try:
                # Poll de mensajes con timeout
                if not self.consumer:
                    break
                
                messages = self.consumer.poll(timeout_ms=1000)
                
                if not messages:
                    continue
                
                for topic_partition, msgs in messages.items():
                    for message in msgs:
                        try:
                            # Extraer métrica
                            metric = message.value
                            
                            # Actualizar estadísticas
                            self.stats["total_messages"] += 1
                            metric_type = metric.get("metric_name", "unknown")
                            self.stats["metrics_by_type"][metric_type] += 1
                            self.stats["last_message_time"] = datetime.now()
                            
                            # Agregar a buffer
                            self.buffer.append(metric)
                            if len(self.buffer) > self.buffer_size:
                                self.buffer.pop(0)
                            
                            # Mostrar en consola
                            formatted = self._format_metric(metric)
                            print(f"  {formatted}")
                            
                            # Chequear alertas
                            alerts = self._check_alerts(metric)
                            for alert in alerts:
                                print(f"  {Fore.RED}{Style.BRIGHT}{alert}{Style.RESET_ALL}")
                            
                            # Guardar a archivo
                            self._save_to_file(metric)
                            
                        except Exception as exc:
                            log.error("Error procesando mensaje: %s", exc)
                
                # Cada 50 mensajes, mostrar stats
                if self.stats["total_messages"] % 50 == 0:
                    self._print_stats()
                    
            except KeyboardInterrupt:
                log.info("Interrupción de teclado detectada")
                self.running = False
                break
            except Exception as exc:
                log.error("Error en bucle de consumo: %s", exc)
                time.sleep(1)
        
        # Cleanup
        self._shutdown()
    
    def _shutdown(self) -> None:
        """Limpieza al cerrar."""
        print(f"\n{Fore.YELLOW}Cerrando consumidor...{Style.RESET_ALL}")
        
        self._print_stats()
        
        if self.consumer:
            log.info("Cerrando conexion con Kafka...")
            self.consumer.close(autocommit=True)
            log.info("Consumidor cerrado")
        
        print(f"{Fore.GREEN}[OK] Consumidor detenido exitosamente{Style.RESET_ALL}")
        print(f"  {Fore.LIGHTBLACK_EX}Metricas guardadas en: {OUTPUT_FILE}{Style.RESET_ALL}\n")


def main() -> None:
    """Puntito de entrada."""
    consumer = MetricsConsumer()
    consumer.run()


if __name__ == "__main__":
    main()
