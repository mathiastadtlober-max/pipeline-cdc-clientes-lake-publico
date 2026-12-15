"""
Etapa 4 — Camada SILVER: reconstrói o estado atual de public.clientes_lake a partir da bronze.

Roda no seu computador (fora do Flink), acessando o Alarik por http://localhost:9000.

Passos:
  1. lista TODOS os objetos de bronze/cdc/clientes_lake/ (com paginação do list_objects_v2);
  2. lê todos os Parquet em um único DataFrame;
  3. para cada id mantém só o último evento (ordenado por lsn; desempate por ts_ms)
     e descarta os ids cujo último evento é 'd';
  4. grava as 6 colunas da tabela em Parquet snappy em
     silver/clientes_lake/dt=AAAA-MM-DD/clientes.parquet  (dt = data de execução, America/Sao_Paulo);
  5. validação: compara COUNT(*) e SUM(total_gasto) da silver com o PostgreSQL.

Variáveis de ambiente (ou .env): ALARIK_ACCESS_KEY, ALARIK_SECRET_KEY,
opcionais S3_ENDPOINT_HOST, S3_BUCKET, ALARIK_REGION, PG_HOST, PG_PORT, PG_DB, PG_USER, PG_PASSWORD.

Uso:
    python silver_clientes.py
    python silver_clientes.py --sem-validacao
"""

import argparse
import io
import os
from datetime import datetime, timedelta, timezone
from decimal import Decimal

import boto3
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from botocore.config import Config

try:
    from dotenv import load_dotenv
    load_dotenv()
except ImportError:
    pass

PREFIXO_BRONZE = "bronze/cdc/clientes_lake/"
PREFIXO_SILVER = "silver/clientes_lake"
COLUNAS_TABELA = ["id", "nome_completo", "dt_cadastro", "dt_ultima_compra", "total_gasto", "qtd_compra"]

SCHEMA_SILVER = pa.schema([
    ("id", pa.int32()),
    ("nome_completo", pa.string()),
    ("dt_cadastro", pa.date32()),
    ("dt_ultima_compra", pa.timestamp("us")),
    ("total_gasto", pa.decimal128(15, 2)),
    ("qtd_compra", pa.int32()),
])


def fuso_sao_paulo():
    try:
        from zoneinfo import ZoneInfo
        return ZoneInfo("America/Sao_Paulo")
    except Exception:
        return timezone(timedelta(hours=-3), "America/Sao_Paulo")


def cliente_s3():
    ak, sk = os.getenv("ALARIK_ACCESS_KEY"), os.getenv("ALARIK_SECRET_KEY")
    if not ak or not sk:
        raise SystemExit("Defina ALARIK_ACCESS_KEY e ALARIK_SECRET_KEY (no ambiente ou no arquivo .env).")
    return boto3.client(
        "s3",
        endpoint_url=os.getenv("S3_ENDPOINT_HOST", "http://localhost:9000"),
        aws_access_key_id=ak,
        aws_secret_access_key=sk,
        region_name=os.getenv("ALARIK_REGION", "us-east-1"),
        config=Config(s3={"addressing_style": "path"}),
    )


def listar_chaves(s3, bucket, prefixo):
    """Lista todas as chaves do prefixo, seguindo a paginação (1000 objetos por página)."""
    chaves, token = [], None
    while True:
        kwargs = {"Bucket": bucket, "Prefix": prefixo}
        if token:
            kwargs["ContinuationToken"] = token
        resp = s3.list_objects_v2(**kwargs)
        chaves += [o["Key"] for o in resp.get("Contents", []) if o["Key"].endswith(".parquet")]
        if not resp.get("IsTruncated"):
            return chaves
        token = resp["NextContinuationToken"]


def ler_bronze(s3, bucket):
    chaves = listar_chaves(s3, bucket, PREFIXO_BRONZE)
    if not chaves:
        raise SystemExit(f"Nenhum arquivo encontrado em s3://{bucket}/{PREFIXO_BRONZE}")
    tabelas = []
    for k in chaves:
        corpo = s3.get_object(Bucket=bucket, Key=k)["Body"].read()
        tabelas.append(pq.read_table(io.BytesIO(corpo)))
    tabela = pa.concat_tables(tabelas, promote_options="default")
    print(f"Bronze: {len(chaves)} arquivos | {tabela.num_rows} eventos")
    return tabela.to_pandas()


def reconstruir_estado(eventos: pd.DataFrame) -> pd.DataFrame:
    """Último evento por id (ordem de lsn, desempate por ts_ms); remove ids cujo último evento é delete."""
    contagem_ops = eventos["op"].value_counts().to_dict()
    print("Eventos por op:", {k: contagem_ops.get(k, 0) for k in ("r", "c", "u", "d")})

    ordenados = eventos.sort_values(["id", "lsn", "ts_ms"], kind="stable")
    ultimos = ordenados.groupby("id", sort=False).tail(1)
    vivos = ultimos[ultimos["op"] != "d"]
    print(f"Ids distintos: {len(ultimos)} | excluídos (último evento 'd'): {len(ultimos) - len(vivos)}")
    return vivos[COLUNAS_TABELA].sort_values("id").reset_index(drop=True)


def gravar_silver(s3, bucket, estado: pd.DataFrame):
    dt = datetime.now(fuso_sao_paulo()).strftime("%Y-%m-%d")
    tabela = pa.Table.from_pandas(estado, schema=SCHEMA_SILVER, preserve_index=False)
    buf = io.BytesIO()
    pq.write_table(tabela, buf, compression="snappy")
    chave = f"{PREFIXO_SILVER}/dt={dt}/clientes.parquet"
    s3.put_object(Bucket=bucket, Key=chave, Body=buf.getvalue())
    print(f"Silver gravada: s3://{bucket}/{chave} ({tabela.num_rows} linhas)")
    return chave


def validar(estado: pd.DataFrame):
    import psycopg2
    conn = psycopg2.connect(
        host=os.getenv("PG_HOST", "127.0.0.1"),
        port=int(os.getenv("PG_PORT", "5434")),
        dbname=os.getenv("PG_DB", "bigdata"),
        user=os.getenv("PG_USER", "admin"),
        password=os.getenv("PG_PASSWORD", "admin"),
    )
    with conn, conn.cursor() as cur:
        cur.execute("SELECT COUNT(*), SUM(total_gasto) FROM public.clientes_lake;")
        pg_count, pg_soma = cur.fetchone()
    conn.close()

    silver_count = len(estado)
    silver_soma = sum((v for v in estado["total_gasto"] if v is not None), Decimal("0"))
    pg_soma = pg_soma or Decimal("0")

    print("\n=== Validação ===")
    print(f"{'':12}{'COUNT':>10}{'SUM(total_gasto)':>22}")
    print(f"{'PostgreSQL':12}{pg_count:>10}{str(pg_soma):>22}")
    print(f"{'Silver':12}{silver_count:>10}{str(silver_soma):>22}")
    ok = (pg_count == silver_count) and (Decimal(pg_soma) == silver_soma)
    print("Resultado:", "OK — silver bate com o PostgreSQL" if ok else "DIVERGENTE")
    return ok


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--sem-validacao", action="store_true", help="não consulta o PostgreSQL")
    args = parser.parse_args()

    bucket = os.getenv("S3_BUCKET", "datalake")
    print(f"Execução: {datetime.now(fuso_sao_paulo()):%Y-%m-%d %H:%M:%S} (America/Sao_Paulo)")
    s3 = cliente_s3()
    eventos = ler_bronze(s3, bucket)
    estado = reconstruir_estado(eventos)
    gravar_silver(s3, bucket, estado)
    if not args.sem_validacao:
        ok = validar(estado)
        raise SystemExit(0 if ok else 1)


if __name__ == "__main__":
    main()
