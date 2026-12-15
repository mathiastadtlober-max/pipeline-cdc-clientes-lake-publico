"""
Etapa 1 — Carga inicial da tabela public.clientes_lake com dados sintéticos (Faker).

Regras de coerência:
  * dt_ultima_compra nunca é anterior a dt_cadastro;
  * clientes com qtd_compra = 0 têm total_gasto = 0 (e dt_ultima_compra NULL,
    pois nunca compraram).

Uso:
    python gerar_dados.py                 # insere 1000 clientes
    python gerar_dados.py --linhas 1500   # quantidade personalizada
    python gerar_dados.py --truncar       # limpa a tabela antes (TRUNCATE ... RESTART IDENTITY)
    python gerar_dados.py --salvar-sql outputs/carga_inicial.sql   # também salva os INSERTs gerados

Conexão lida de variáveis de ambiente (ou do arquivo .env): PG_HOST, PG_PORT, PG_DB, PG_USER, PG_PASSWORD.
"""

import argparse
import os
import random
from datetime import date, datetime, time, timedelta
from decimal import Decimal, ROUND_HALF_UP

import psycopg2
from psycopg2.extras import execute_values
from faker import Faker

try:
    from dotenv import load_dotenv
    load_dotenv()
except ImportError:
    pass


def conectar():
    return psycopg2.connect(
        host=os.getenv("PG_HOST", "127.0.0.1"),
        port=int(os.getenv("PG_PORT", "5434")),
        dbname=os.getenv("PG_DB", "bigdata"),
        user=os.getenv("PG_USER", "admin"),
        password=os.getenv("PG_PASSWORD", "admin"),
    )


def gerar_cliente(fake: Faker, agora: datetime):
    """Gera um cliente coerente: (nome, dt_cadastro, dt_ultima_compra, total_gasto, qtd_compra)."""
    nome = fake.name()
    dt_cadastro = fake.date_between(start_date="-5y", end_date="today")

    # ~15% dos clientes nunca compraram
    if random.random() < 0.15:
        return nome, dt_cadastro, None, Decimal("0.00"), 0

    qtd_compra = random.randint(1, 60)
    ticket_medio = Decimal(str(random.uniform(25, 450)))
    total_gasto = (ticket_medio * qtd_compra).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)

    inicio = datetime.combine(dt_cadastro, time.min)
    segundos = max(int((agora - inicio).total_seconds()), 0)
    dt_ultima_compra = inicio + timedelta(seconds=random.randint(0, segundos))
    return nome, dt_cadastro, dt_ultima_compra.replace(microsecond=0), total_gasto, qtd_compra


def sql_literal(valor):
    if valor is None:
        return "NULL"
    if isinstance(valor, (int, Decimal)):
        return str(valor)
    if isinstance(valor, (date, datetime)):
        return f"'{valor.isoformat(sep=' ') if isinstance(valor, datetime) else valor.isoformat()}'"
    return "'" + str(valor).replace("'", "''") + "'"


def main():
    parser = argparse.ArgumentParser(description="Carga inicial de public.clientes_lake com Faker")
    parser.add_argument("--linhas", type=int, default=1000, help="quantidade de clientes (mínimo 1000)")
    parser.add_argument("--truncar", action="store_true", help="TRUNCATE na tabela antes de inserir")
    parser.add_argument("--salvar-sql", help="caminho para salvar os INSERTs gerados (evidência)")
    parser.add_argument("--seed", type=int, default=None, help="semente para reprodutibilidade")
    args = parser.parse_args()

    if args.linhas < 1000:
        parser.error("o trabalho pede no mínimo 1000 linhas")

    if args.seed is not None:
        random.seed(args.seed)
        Faker.seed(args.seed)

    fake = Faker("pt_BR")
    agora = datetime.now()
    linhas = [gerar_cliente(fake, agora) for _ in range(args.linhas)]

    with conectar() as conn, conn.cursor() as cur:
        if args.truncar:
            cur.execute("TRUNCATE TABLE public.clientes_lake RESTART IDENTITY;")
        execute_values(
            cur,
            """INSERT INTO public.clientes_lake
                   (nome_completo, dt_cadastro, dt_ultima_compra, total_gasto, qtd_compra)
               VALUES %s""",
            linhas,
            page_size=500,
        )
        cur.execute("SELECT COUNT(*), SUM(total_gasto) FROM public.clientes_lake;")
        total, soma = cur.fetchone()

    if args.salvar_sql:
        os.makedirs(os.path.dirname(args.salvar_sql) or ".", exist_ok=True)
        with open(args.salvar_sql, "w", encoding="utf-8") as f:
            f.write("-- Carga inicial gerada por gerar_dados.py (Faker pt_BR)\n")
            for l in linhas:
                f.write(
                    "INSERT INTO public.clientes_lake "
                    "(nome_completo, dt_cadastro, dt_ultima_compra, total_gasto, qtd_compra) VALUES ("
                    + ", ".join(sql_literal(v) for v in l) + ");\n"
                )
        print(f"INSERTs salvos em {args.salvar_sql}")

    print(f"{len(linhas)} clientes inseridos.")
    print(f"Tabela agora: COUNT = {total} | SUM(total_gasto) = {soma}")


if __name__ == "__main__":
    main()
