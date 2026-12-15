"""
Etapa 3 — Camada BRONZE: job PyFlink (Kafka/Debezium -> Alarik S3, Parquet snappy).

Fluxo:
  KafkaSource (tópico do Debezium)
    -> flat_map: converte o envelope Debezium em uma linha
       (op, lsn, ts_ms, id, nome_completo, dt_cadastro, dt_ultima_compra, total_gasto, qtd_compra)
       + campo auxiliar "dt" (data do evento em America/Sao_Paulo)
    -> key_by(dt) + janela de tempo de processamento de 30 s (micro-lote)
    -> ProcessWindowFunction: monta a tabela com pyarrow e grava 1 arquivo por partição/janela em
       s3://datalake/bronze/cdc/clientes_lake/dt=AAAA-MM-DD/eventos-<epoch_ms>.parquet
    -> print() (sink terminal)

Credenciais: lidas de variáveis de ambiente no momento da submissão (nunca no código):
    ALARIK_ACCESS_KEY, ALARIK_SECRET_KEY  (opcionais: ALARIK_REGION, S3_ENDPOINT, S3_BUCKET,
    KAFKA_BOOTSTRAP, KAFKA_TOPIC, JANELA_SEGUNDOS)

Submissão (a partir do host):
    docker cp g1_pipeline.py flink-jobmanager:/opt/flink/g1_pipeline.py
    docker exec -it -e ALARIK_ACCESS_KEY -e ALARIK_SECRET_KEY flink-jobmanager \
        flink run -d -py /opt/flink/g1_pipeline.py
"""

import io
import json
import os
import time
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal

# ---------------------------------------------------------------------------
# Configuração
# ---------------------------------------------------------------------------
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "bigdata.cdc.public.clientes_lake")
KAFKA_GROUP = os.getenv("KAFKA_GROUP", "g1-bronze-clientes-lake")
S3_ENDPOINT = os.getenv("S3_ENDPOINT", "http://alarik:8080")
S3_BUCKET = os.getenv("S3_BUCKET", "datalake")
S3_REGION = os.getenv("ALARIK_REGION", "us-east-1")
PREFIXO_BRONZE = "bronze/cdc/clientes_lake"
JANELA_SEGUNDOS = int(os.getenv("JANELA_SEGUNDOS", "30"))

EPOCH_DATE = date(1970, 1, 1)
EPOCH_DT = datetime(1970, 1, 1)


def fuso_sao_paulo():
    """America/Sao_Paulo; se o container não tiver tzdata, usa UTC-3 (sem horário de verão desde 2019)."""
    try:
        from zoneinfo import ZoneInfo
        return ZoneInfo("America/Sao_Paulo")
    except Exception:
        return timezone(timedelta(hours=-3), "America/Sao_Paulo")


TZ_SP = fuso_sao_paulo()


# ---------------------------------------------------------------------------
# Conversão do envelope Debezium -> linha da bronze
# ---------------------------------------------------------------------------
def _data(v):
    """DATE do Debezium = dias desde 1970-01-01 (int)."""
    if v is None:
        return None
    if isinstance(v, str):
        return date.fromisoformat(v)
    return EPOCH_DATE + timedelta(days=int(v))


def _timestamp(v):
    """TIMESTAMP (sem fuso) do Debezium = microssegundos desde a época (int)."""
    if v is None:
        return None
    if isinstance(v, str):
        return datetime.fromisoformat(v)
    return EPOCH_DT + timedelta(microseconds=int(v))


def _decimal(v):
    """NUMERIC chega como string por causa de decimal.handling.mode=string."""
    if v is None:
        return None
    return Decimal(str(v)).quantize(Decimal("0.01"))


def _int(v):
    return None if v is None else int(v)


def converter_evento(valor_json):
    """Recebe o valor (string JSON) da mensagem do Debezium e devolve a linha da bronze (dict) ou None."""
    if not valor_json:
        return None  # tombstone / mensagem vazia
    ev = json.loads(valor_json)
    if "payload" in ev and "op" not in ev:  # caso o conversor esteja com schemas habilitados
        ev = ev["payload"]

    op = ev.get("op")
    if op not in ("c", "u", "d", "r"):
        return None  # ignora truncate ('t'), heartbeats etc.

    source = ev.get("source") or {}
    ts_ms = ev.get("ts_ms") or source.get("ts_ms")
    dados = (ev.get("before") if op == "d" else ev.get("after")) or {}

    return {
        "op": op,
        "lsn": _int(source.get("lsn")),
        "ts_ms": _int(ts_ms),
        "id": _int(dados.get("id")),
        "nome_completo": dados.get("nome_completo"),
        "dt_cadastro": _data(dados.get("dt_cadastro")),
        "dt_ultima_compra": _timestamp(dados.get("dt_ultima_compra")),
        "total_gasto": _decimal(dados.get("total_gasto")),
        "qtd_compra": _int(dados.get("qtd_compra")),
        # partição: data do evento no fuso de São Paulo
        "dt": datetime.fromtimestamp(int(ts_ms) / 1000, tz=TZ_SP).strftime("%Y-%m-%d"),
    }


COLUNAS_BRONZE = ["op", "lsn", "ts_ms", "id", "nome_completo", "dt_cadastro",
                  "dt_ultima_compra", "total_gasto", "qtd_compra"]


def schema_bronze():
    import pyarrow as pa
    return pa.schema([
        ("op", pa.string()),
        ("lsn", pa.int64()),
        ("ts_ms", pa.int64()),
        ("id", pa.int32()),
        ("nome_completo", pa.string()),
        ("dt_cadastro", pa.date32()),
        ("dt_ultima_compra", pa.timestamp("us")),
        ("total_gasto", pa.decimal128(15, 2)),
        ("qtd_compra", pa.int32()),
    ])


def eventos_para_parquet(eventos):
    """Monta a tabela pyarrow (sem a coluna auxiliar dt) e devolve os bytes Parquet snappy."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    linhas = [{c: e.get(c) for c in COLUNAS_BRONZE} for e in eventos]
    tabela = pa.Table.from_pylist(linhas, schema=schema_bronze())
    buf = io.BytesIO()
    pq.write_table(tabela, buf, compression="snappy")
    return buf.getvalue(), tabela.num_rows


def criar_cliente_s3(endpoint, access_key, secret_key, region):
    import boto3
    from botocore.config import Config
    return boto3.client(
        "s3",
        endpoint_url=endpoint,
        aws_access_key_id=access_key,
        aws_secret_access_key=secret_key,
        region_name=region,
        config=Config(s3={"addressing_style": "path"}),
    )


# ---------------------------------------------------------------------------
# Job PyFlink
# ---------------------------------------------------------------------------
def montar_job():
    from pyflink.common import Types, WatermarkStrategy
    from pyflink.common.serialization import SimpleStringSchema
    from pyflink.common.time import Time
    from pyflink.datastream import StreamExecutionEnvironment
    from pyflink.datastream.connectors.kafka import KafkaOffsetsInitializer, KafkaSource
    from pyflink.datastream.functions import ProcessWindowFunction
    from pyflink.datastream.window import TumblingProcessingTimeWindows

    access_key = os.getenv("ALARIK_ACCESS_KEY")
    secret_key = os.getenv("ALARIK_SECRET_KEY")
    if not access_key or not secret_key:
        raise SystemExit(
            "Defina ALARIK_ACCESS_KEY e ALARIK_SECRET_KEY no ambiente "
            "(ex.: docker exec -e ALARIK_ACCESS_KEY -e ALARIK_SECRET_KEY flink-jobmanager flink run ...)"
        )

    class GravaParquetS3(ProcessWindowFunction):
        """Ao fim de cada janela, grava todos os eventos daquela partição (dt) em um único Parquet."""

        def __init__(self, endpoint, bucket, region, ak, sk):
            self.endpoint, self.bucket, self.region = endpoint, bucket, region
            self.ak, self.sk = ak, sk
            self.s3 = None

        def open(self, runtime_context):
            # um cliente S3 por operador
            self.s3 = criar_cliente_s3(self.endpoint, self.ak, self.sk, self.region)

        def process(self, dt, context, eventos):
            corpo, n = eventos_para_parquet(list(eventos))
            chave = f"{PREFIXO_BRONZE}/dt={dt}/eventos-{int(time.time() * 1000)}.parquet"
            self.s3.put_object(Bucket=self.bucket, Key=chave, Body=corpo)
            yield f"s3://{self.bucket}/{chave} ({n} eventos)"

    def converter(valor):
        linha = converter_evento(valor)
        if linha is not None:
            yield linha

    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_parallelism(1)
    # checkpoint periódico (o KafkaSource confirma os offsets no grupo de consumidores)
    env.enable_checkpointing(JANELA_SEGUNDOS * 1000)

    fonte = (
        KafkaSource.builder()
        .set_bootstrap_servers(KAFKA_BOOTSTRAP)
        .set_topics(KAFKA_TOPIC)
        .set_group_id(KAFKA_GROUP)
        .set_starting_offsets(KafkaOffsetsInitializer.earliest())  # relê o tópico desde o início; a silver deduplica
        .set_value_only_deserializer(SimpleStringSchema())
        .build()
    )

    (
        env.from_source(fonte, WatermarkStrategy.no_watermarks(), "debezium-clientes_lake")
        .flat_map(converter)
        .key_by(lambda e: e["dt"], key_type=Types.STRING())
        .window(TumblingProcessingTimeWindows.of(Time.seconds(JANELA_SEGUNDOS)))
        .process(GravaParquetS3(S3_ENDPOINT, S3_BUCKET, S3_REGION, access_key, secret_key), Types.STRING())
        .print()
    )

    env.execute("g1_pipeline - CDC clientes_lake -> bronze (Alarik)")


if __name__ == "__main__":
    montar_job()
