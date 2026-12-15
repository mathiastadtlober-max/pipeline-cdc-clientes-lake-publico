"""
Etapa 5 — Gera (com Faker) o arquivo sql/03_operacoes.sql com operações para testar o pipeline.

Conteúdo gerado:
  * 50 INSERT   (clientes novos, coerentes)
  * 100 UPDATE  (cada um registra uma compra: qtd_compra + 1, total_gasto + valor,
                 dt_ultima_compra = instante da compra)
  * 30 DELETE
  * um id atualizado várias vezes (5x) e um id atualizado (3x) e depois excluído.

Os ids de UPDATE/DELETE são escolhidos entre os que já existem na tabela
(por isso o script consulta o banco). Cada comando roda em autocommit,
gerando um evento CDC próprio.

Uso:
    python gerar_operacoes.py              # só gera sql/03_operacoes.sql
    python gerar_operacoes.py --executar   # gera e executa no PostgreSQL

Ou execute o arquivo depois pelo psql:
    docker exec -i postgres psql -U admin -d bigdata < sql/03_operacoes.sql
"""

import argparse
import os
import random
from datetime import datetime, timedelta
from decimal import Decimal, ROUND_HALF_UP

from faker import Faker

from gerar_dados import conectar, gerar_cliente, sql_literal

N_INSERT, N_UPDATE, N_DELETE = 50, 100, 30
UPDATES_ID_MULTI = 5          # id atualizado várias vezes
UPDATES_ID_ANTES_DELETE = 3   # id atualizado e depois excluído


def update_compra(id_, momento: datetime) -> str:
    valor = Decimal(str(random.uniform(15, 600))).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
    return (
        "UPDATE public.clientes_lake SET "
        "qtd_compra = qtd_compra + 1, "
        f"total_gasto = total_gasto + {valor}, "
        f"dt_ultima_compra = '{momento:%Y-%m-%d %H:%M:%S}' "
        f"WHERE id = {id_};"
    )


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--saida", default="sql/03_operacoes.sql")
    parser.add_argument("--executar", action="store_true", help="executa os comandos no PostgreSQL")
    parser.add_argument("--seed", type=int, default=None)
    args = parser.parse_args()

    if args.seed is not None:
        random.seed(args.seed)
        Faker.seed(args.seed)
    fake = Faker("pt_BR")

    with conectar() as conn, conn.cursor() as cur:
        cur.execute("SELECT id FROM public.clientes_lake ORDER BY id;")
        ids = [r[0] for r in cur.fetchall()]

    precisa = 2 + (N_UPDATE - UPDATES_ID_MULTI - UPDATES_ID_ANTES_DELETE) + (N_DELETE - 1)
    if len(ids) < precisa:
        raise SystemExit(f"A tabela tem {len(ids)} linhas; rode gerar_dados.py antes (precisa de pelo menos {precisa}).")

    random.shuffle(ids)
    id_multi = ids.pop()            # atualizado 5x, continua existindo
    id_upd_del = ids.pop()          # atualizado 3x e depois excluído
    ids_delete = [ids.pop() for _ in range(N_DELETE - 1)]
    pool_update = ids               # ids restantes (não serão excluídos)

    # Instantes das compras: crescentes, a partir de agora (nunca antes de dt_cadastro)
    momento = datetime.now().replace(microsecond=0)
    def proximo_momento():
        nonlocal momento
        momento += timedelta(seconds=random.randint(5, 120))
        return momento

    inserts = []
    agora = datetime.now()
    for _ in range(N_INSERT):
        nome, dt_cad, dt_ult, total, qtd = gerar_cliente(fake, agora)
        inserts.append(
            "INSERT INTO public.clientes_lake "
            "(nome_completo, dt_cadastro, dt_ultima_compra, total_gasto, qtd_compra) VALUES ("
            + ", ".join(sql_literal(v) for v in (nome, dt_cad, dt_ult, total, qtd)) + ");"
        )

    # 100 updates = 5 (id_multi) + 3 (id_upd_del) + 92 em ids variados
    alvos_update = [id_multi] * UPDATES_ID_MULTI + [id_upd_del] * UPDATES_ID_ANTES_DELETE
    alvos_update += random.sample(pool_update, N_UPDATE - len(alvos_update))
    random.shuffle(alvos_update)
    # garante que os updates de id_upd_del aconteçam antes do DELETE dele (o DELETE vem depois de todos)
    updates = [update_compra(i, proximo_momento()) for i in alvos_update]

    deletes = [f"DELETE FROM public.clientes_lake WHERE id = {i};" for i in ids_delete]
    deletes.append(f"DELETE FROM public.clientes_lake WHERE id = {id_upd_del};  -- atualizado {UPDATES_ID_ANTES_DELETE}x antes")

    linhas = [
        "-- Etapa 5 — Operações para testar o pipeline (gerado por gerar_operacoes.py com Faker)",
        f"-- Gerado em {datetime.now():%Y-%m-%d %H:%M:%S}",
        f"-- {N_INSERT} INSERT | {N_UPDATE} UPDATE | {N_DELETE} DELETE",
        f"-- id atualizado {UPDATES_ID_MULTI}x: {id_multi}",
        f"-- id atualizado {UPDATES_ID_ANTES_DELETE}x e depois excluído: {id_upd_del}",
        "-- Sem BEGIN/COMMIT: cada comando é uma transação (um evento CDC por linha).",
        "",
        "-- ===== INSERTs =====",
        *inserts,
        "",
        "-- ===== UPDATEs (registro de compra) =====",
        *updates,
        "",
        "-- ===== DELETEs =====",
        *deletes,
        "",
        "-- Validação (comparar com a saída do silver_clientes.py)",
        "SELECT COUNT(*), SUM(total_gasto) FROM public.clientes_lake;",
        "",
    ]
    os.makedirs(os.path.dirname(args.saida) or ".", exist_ok=True)
    with open(args.saida, "w", encoding="utf-8") as f:
        f.write("\n".join(linhas))
    print(f"Arquivo gerado: {args.saida}")
    print(f"  id atualizado {UPDATES_ID_MULTI}x: {id_multi}")
    print(f"  id atualizado {UPDATES_ID_ANTES_DELETE}x e excluído: {id_upd_del}")

    if args.executar:
        comandos = inserts + updates + deletes
        conn = conectar()
        conn.autocommit = True
        with conn.cursor() as cur:
            for cmd in comandos:
                cur.execute(cmd)
            cur.execute("SELECT COUNT(*), SUM(total_gasto) FROM public.clientes_lake;")
            total, soma = cur.fetchone()
        conn.close()
        print(f"{len(comandos)} comandos executados.")
        print(f"PostgreSQL agora: COUNT = {total} | SUM(total_gasto) = {soma}")


if __name__ == "__main__":
    main()
