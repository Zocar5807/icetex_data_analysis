"""
kafka/producer_metrics.py
=========================
Productor de métricas en tiempo real para Apache Kafka.

Esta funcionsita lee métricas agregadas directamente del Data Warehouse
(específicamente de la vista materializada mv_impacto_macro_desplazamiento)
y las publica a un tópico de Kafka para monitoreo en tiempo real.

IMPORTANTE: Las métricas provienen exclusivamente del DW (PostgreSQL), 
NO del CSV original. Esto garantiza integridad y trazabilidad de los datos.

Métricas publicadas:
    1. total_beneficiarios: Volumen total de créditos educativos
    2. pib_miles_millones_promedio: Indicador macroeconómico regional  
    3. densidad_credito_pib: Ratio beneficiarios/PIB (eficiencia del programa)
    4. variacion_yoy_pct: Variación interanual de beneficiarios
    5. participacion_sector_pct: Cuota de mercado por sector educativo

ICETEX - Dirección de Analítica y Gestión de Datos
"""

from __future__ import annotations

import json
import logging
import os
import signal
import sys
import time
from dataclasses import asdict, dataclass
from datetime import datetime
from typing import Any

import pandas as pd
from kafka import KafkaProducer
from kafka.errors import KafkaError, NoBrokersAvailable
from sqlalchemy import create_engine, text

# ─── Configuracionsita de logging ───────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(name)s | %(levelname)s | %(message)s",
    handlers=[
        logging.StreamHandler(sys.stdout),
        logging.FileHandler("kafka/producer.log", encoding="utf-8"),
    ],
)
log = logging.getLogger(__name__)

# ─── Configuracionsita de Kafka ─────────────────────────────────────────────
KAFKA_BOOTSTRAP_SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC = os.environ.get("KAFKA_TOPIC", "icetex-metrics")

# ─── Configuracionsita de la base de datos ───────────────────────────────────
DB_URI = os.environ.get(
    "ICETEX_DW_URI",
    "postgresql+psycopg2://icetex:icetex@localhost:5433/icetex_ods_dw"
)

# ─── Intervalo de publicación (segundos) ────────────────────────────────────
PUBLISH_INTERVAL = int(os.environ.get("PUBLISH_INTERVAL", "10"))


@dataclass
class IcetexMetric:
    """
    Modelito de datos para métricas de ICETEX.
    
    Esta estructurita define el formato estándar de las métricas
    que publicamos a Kafka.
    """
    timestamp: str
    metric_name: str
    value: float | int
    unit: str
    window: str
    dimensions: dict[str, Any]  # Contexto adicional (departamento, sector, etc.)
    
    def to_json(self) -> str:
        """Convierte la métrica a JSON string."""
        return json.dumps(asdict(self), ensure_ascii=False, default=str)


class MetricsProducer:
    """
    Productorcito de métricas para ICETEX.
    
    Se encarga de:
    1. Conectar a PostgreSQL (DW)
    2. Calcular métricas desde la vista materializada
    3. Publicar a Kafka topic
    """
    
    def __init__(self) -> None:
        self.producer: KafkaProducer | None = None
        self.engine = None
        self.running = False
        
        # Setup signal handlers para shutdown graceful
        signal.signal(signal.SIGINT, self._signal_handler)
        signal.signal(signal.SIGTERM, self._signal_handler)
        
    def _signal_handler(self, signum: int, frame: Any) -> None:
        """Handlersito para señales de terminación."""
        log.info("Señal de terminación recibida (signal=%d). Cerrando productor...", signum)
        self.running = False
        
    def _connect_kafka(self) -> bool:
        """
        Establece conexión con el broker de Kafka.
        
        Returns:
            True si conecta exitosamente, False otherwise.
        """
        try:
            log.info("Conectando a Kafka en: %s", KAFKA_BOOTSTRAP_SERVERS)
            self.producer = KafkaProducer(
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                value_serializer=lambda v: json.dumps(v, ensure_ascii=False, default=str).encode("utf-8"),
                key_serializer=lambda k: k.encode("utf-8") if k else None,
                acks="all",  # Esperar confirmación de todos los replicas
                retries=3,
                retry_backoff_ms=1000,
                linger_ms=100,  # Pequeño batching para eficiencia
                compression_type="gzip",  # Compresión para reducir tráfico
            )
            log.info("Conexión exitosa con Kafka!")
            return True
        except NoBrokersAvailable:
            log.error("No se pudo conectar a Kafka. ¿Está el broker corriendo?")
            return False
        except Exception as exc:
            log.error("Error conectando a Kafka: %s", exc)
            return False
    
    def _connect_db(self) -> bool:
        """
        Establece conexión con el Data Warehouse.
        
        Returns:
            True si conecta exitosamente, False otherwise.
        """
        try:
            log.info("Conectando a PostgreSQL DW...")
            self.engine = create_engine(DB_URI)
            # Test connection
            with self.engine.connect() as conn:
                result = conn.execute(text("SELECT 1"))
                result.fetchone()
            log.info("Conexión exitosa con PostgreSQL DW!")
            return True
        except Exception as exc:
            log.error("Error conectando a PostgreSQL: %s", exc)
            return False
    
    def _fetch_metrics_from_dw(self) -> list[IcetexMetric]:
        """
        Queriesita que extrae métricas agregadas del Data Warehouse.
        
        Lee de la vista materializada mv_impacto_macro_desplazamiento
        para obtener métricas de negocio actualizadas.
        
        Returns:
            Lista de métricas listas para publicar.
        """
        metrics: list[IcetexMetric] = []
        
        if not self.engine:
            log.error("No hay conexión a la base de datos")
            return metrics
        
        try:
            # ─── Query 1: Métricas globales ─────────────────────────────────
            # Usamos el año más reciente con datos de PIB para métricas macroeconómicas
            query_global = """
                SELECT 
                    SUM(total_beneficiarios) as total_beneficiarios,
                    AVG(pib_miles_millones_promedio) as pib_promedio_nacional,
                    SUM(total_beneficiarios) / NULLIF(AVG(pib_miles_millones_promedio), 0) as densidad_credito_global
                FROM mv_impacto_macro_desplazamiento
                WHERE vigencia = (
                    SELECT MAX(vigencia) FROM mv_impacto_macro_desplazamiento
                    WHERE pib_miles_millones_promedio IS NOT NULL
                )
            """
            
            with self.engine.connect() as conn:
                df_global = pd.read_sql(query_global, conn)
                
                if not df_global.empty:
                    row = df_global.iloc[0]
                    
                    # Métrica 1: Total de beneficiarios (métrica de volumen)
                    if pd.notna(row["total_beneficiarios"]):
                        metrics.append(IcetexMetric(
                            timestamp=datetime.now().isoformat(),
                            metric_name="total_beneficiarios_nacional",
                            value=int(row["total_beneficiarios"]),
                            unit="beneficiarios",
                            window="anio_con_pib",
                            dimensions={
                                "vigencia": "latest_with_pib",
                                "scope": "nacional",
                                "descripcion": "Volumen total de nuevos beneficiarios ICETEX en el año más reciente con datos de PIB"
                            }
                        ))
                    
                    # Métrica 2: PIB promedio (métrica macroeconómica)
                    if pd.notna(row["pib_promedio_nacional"]):
                        metrics.append(IcetexMetric(
                            timestamp=datetime.now().isoformat(),
                            metric_name="pib_promedio_nacional",
                            value=float(row["pib_promedio_nacional"]),
                            unit="miles_millones_cop",
                            window="anio_con_pib",
                            dimensions={
                                "vigencia": "latest_with_pib",
                                "scope": "nacional",
                                "descripcion": "PIB promedio nacional en miles de millones de COP"
                            }
                        ))
                    
                    # Métrica 3: Densidad de crédito (métrica de eficiencia/impacto)
                    if pd.notna(row["densidad_credito_global"]):
                        metrics.append(IcetexMetric(
                            timestamp=datetime.now().isoformat(),
                            metric_name="densidad_credito_global",
                            value=float(row["densidad_credito_global"]),
                            unit="beneficiarios_por_billon_pib",
                            window="anio_con_pib",
                            dimensions={
                                "vigencia": "latest_with_pib",
                                "scope": "nacional",
                                "descripcion": "Número de beneficiarios por cada billón de PIB (eficiencia del programa)"
                            }
                        ))
            
            # ─── Query 2: Métricas por sector (OFICIAL vs PRIVADO) ────────
            query_sector = """
                SELECT 
                    sector_ies,
                    SUM(total_beneficiarios) as total_beneficiarios,
                    AVG(participacion_sector_pct) as participacion_promedio,
                    AVG(variacion_yoy_pct) as variacion_yoy_promedio
                FROM mv_impacto_macro_desplazamiento
                WHERE vigencia = (SELECT MAX(vigencia) FROM mv_impacto_macro_desplazamiento)
                GROUP BY sector_ies
            """
            
            with self.engine.connect() as conn:
                df_sector = pd.read_sql(query_sector, conn)
                
                for _, row in df_sector.iterrows():
                    sector = row["sector_ies"]
                    
                    # Métrica 4: Participación por sector (métrica de distribución)
                    if pd.notna(row["participacion_promedio"]):
                        metrics.append(IcetexMetric(
                            timestamp=datetime.now().isoformat(),
                            metric_name=f"participacion_sector_{sector.lower()}",
                            value=float(row["participacion_promedio"]),
                            unit="porcentaje",
                            window="anio_actual",
                            dimensions={
                                "vigencia": "latest",
                                "sector_ies": sector,
                                "scope": "sectorial",
                                "descripcion": f"Cuota de mercado del sector {sector}"
                            }
                        ))
                    
                    # Métrica 5: Variación YoY por sector (métrica de tendencia)
                    metrics.append(IcetexMetric(
                        timestamp=datetime.now().isoformat(),
                        metric_name=f"variacion_yoy_{sector.lower()}",
                        value=float(row["variacion_yoy_promedio"]) if pd.notna(row["variacion_yoy_promedio"]) else 0.0,
                        unit="porcentaje",
                        window="interanual",
                        dimensions={
                            "vigencia": "latest",
                            "sector_ies": sector,
                            "scope": "sectorial",
                            "descripcion": f"Variación interanual de beneficiarios en sector {sector}"
                        }
                    ))
            
            # ─── Query 3: Top 5 departamentos por volumen ─────────────────
            query_top_deptos = """
                SELECT 
                    departamento,
                    total_beneficiarios,
                    pib_miles_millones_promedio,
                    densidad_credito_pib
                FROM mv_impacto_macro_desplazamiento
                WHERE vigencia = (SELECT MAX(vigencia) FROM mv_impacto_macro_desplazamiento)
                  AND sector_ies = 'PRIVADO'
                ORDER BY total_beneficiarios DESC
                LIMIT 5
            """
            
            with self.engine.connect() as conn:
                df_top = pd.read_sql(query_top_deptos, conn)
                
                for _, row in df_top.iterrows():
                    depto = row["departamento"]
                    
                    metrics.append(IcetexMetric(
                        timestamp=datetime.now().isoformat(),
                        metric_name=f"beneficiarios_top_{depto.lower().replace(' ', '_')}",
                        value=int(row["total_beneficiarios"]),
                        unit="beneficiarios",
                        window="anio_actual",
                        dimensions={
                            "vigencia": "latest",
                            "departamento": depto,
                            "sector_ies": "PRIVADO",
                            "scope": "departamental",
                            "descripcion": f"Volumen de beneficiarios en {depto} (sector privado)"
                        }
                    ))
            
            log.info("Métricas extraídas del DW: %d registros", len(metrics))
            return metrics
            
        except Exception as exc:
            log.error("Error consultando el DW: %s", exc)
            return metrics
    
    def _publish_metric(self, metric: IcetexMetric) -> bool:
        """
        Publica una métrica individual al tópico de Kafka.
        
        Args:
            metric: La métrica a publicar.
            
        Returns:
            True si se publicó exitosamente, False otherwise.
        """
        if not self.producer:
            log.error("Productor de Kafka no inicializado")
            return False
        
        try:
            # Usamos el nombre de la métrica como key para particionamiento
            key = metric.metric_name
            value = asdict(metric)
            
            # Envío asíncrono con callback
            future = self.producer.send(
                KAFKA_TOPIC,
                key=key,
                value=value
            )
            
            # Esperar confirmación (bloquea brevemente)
            record_metadata = future.get(timeout=10)
            
            log.debug(
                "Métrica publicada | topic=%s partition=%d offset=%d metric=%s",
                record_metadata.topic,
                record_metadata.partition,
                record_metadata.offset,
                metric.metric_name
            )
            return True
            
        except KafkaError as ke:
            log.error("Error de Kafka publicando métrica %s: %s", metric.metric_name, ke)
            return False
        except Exception as exc:
            log.error("Error inesperado publicando métrica %s: %s", metric.metric_name, exc)
            return False
    
    def run(self) -> None:
        """
        Buclecito principal del productor.
        
        Lee métricas del DW y las publica a Kafka periódicamente.
        """
        log.info("=" * 60)
        log.info("Iniciando ICETEX Metrics Producer")
        log.info("=" * 60)
        log.info("Configuración:")
        log.info("  - Kafka Bootstrap: %s", KAFKA_BOOTSTRAP_SERVERS)
        log.info("  - Topic: %s", KAFKA_TOPIC)
        _safe_uri = DB_URI.split("@")[-1] if "@" in DB_URI else DB_URI
        log.info("  - DB: postgresql+psycopg2://***:***@%s", _safe_uri)
        log.info("  - Intervalo: %d segundos", PUBLISH_INTERVAL)
        log.info("=" * 60)
        
        # Conectar a ambos sistemas
        if not self._connect_kafka():
            log.error("No se pudo conectar a Kafka. Saliendo...")
            sys.exit(1)
        
        if not self._connect_db():
            log.error("No se pudo conectar al DW. Saliendo...")
            sys.exit(1)
        
        self.running = True
        iteration = 0
        
        log.info("Productor listo! Publicando métricas cada %d segundos...", PUBLISH_INTERVAL)
        log.info("Presiona Ctrl+C para detener.")
        
        while self.running:
            try:
                iteration += 1
                log.info("--- Iteración #%d ---", iteration)
                
                # 1. Extraer métricas del DW
                metrics = self._fetch_metrics_from_dw()
                
                if not metrics:
                    log.warning("No se obtuvieron métricas del DW")
                else:
                    log.info("Publicando %d métricas a Kafka...", len(metrics))
                    
                    # 2. Publicar cada métrica
                    published = 0
                    failed = 0
                    
                    for metric in metrics:
                        if self._publish_metric(metric):
                            published += 1
                        else:
                            failed += 1
                    
                    log.info("Resultado: %d publicadas, %d fallidas", published, failed)
                
                # 3. Forzar flush para asegurar entrega
                if self.producer:
                    self.producer.flush()
                
                # 4. Esperar hasta siguiente iteración
                log.info("Esperando %d segundos...", PUBLISH_INTERVAL)
                
                # Espera con chequeo periódico de señales
                for _ in range(PUBLISH_INTERVAL):
                    if not self.running:
                        break
                    time.sleep(1)
                    
            except Exception as exc:
                log.error("Error en bucle principal: %s", exc)
                time.sleep(5)  # Esperar antes de reintentar
        
        # Cleanup
        self._shutdown()
    
    def _shutdown(self) -> None:
        """Limpieza de recursos al cerrar."""
        log.info("Cerrando conexiones...")
        
        if self.producer:
            log.info("Flush final de Kafka...")
            self.producer.flush(timeout=30)
            self.producer.close(timeout=10)
            log.info("Productor de Kafka cerrado")
        
        if self.engine:
            self.engine.dispose()
            log.info("Pool de conexiones PostgreSQL cerrado")
        
        log.info("Productor detenido exitosamente")


def main() -> None:
    """Puntito de entrada principal."""
    producer = MetricsProducer()
    producer.run()


if __name__ == "__main__":
    main()
