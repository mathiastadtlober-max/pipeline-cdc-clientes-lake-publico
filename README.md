# Pipeline CDC para Data Lake (Bronze e Silver)

Trabalho individual — Big Data · Prof. Me. Fahad Kalil · Atitus Educação

**Integrante:** Mathias Karling Stadtlober

```
PostgreSQL (clientes_lake) ──► Debezium (Kafka Connect) ──► Kafka ──► PyFlink (g1_pipeline.py) ──► Alarik: bronze/
                                                                                                         │
                                                       silver_clientes.py (no host) ◄────────────────────┘ ──► Alarik: silver/
```

| Componente | Função |
|---|---|
| PostgreSQL 17 | Tabela `public.clientes_lake`, com `wal_level=logical` |
| Debezium (Kafka Connect) | Lê o WAL via `pgoutput` e publica os eventos no tópico `bigdata.cdc.public.clientes_lake` |
| Kafka | Guarda os eventos |
| Flink (PyFlink + boto3 + pyarrow) | Converte os eventos e grava micro-lotes Parquet snappy na **bronze** |
| Alarik (S3) | Bucket `datalake` com as camadas `bronze/` e `silver/` |
| KafBat UI · Flink Dashboard · Alarik Console | Monitoramento |

## Estrutura

```
README.md
requirements.txt        dependências dos scripts que rodam no host
.env.example            modelo das variáveis de ambiente (copie para .env, que não vai para o Git)
g1_pipeline.py          job PyFlink: Kafka → bronze
gerar_dados.py          carga inicial com Faker (≥ 1000 linhas coerentes)
gerar_operacoes.py      gera (com Faker) o sql/03_operacoes.sql da Etapa 5
silver_clientes.py      bronze → silver + validação com o PostgreSQL
sql/01_tabela.sql       criação da tabela
sql/02_replicacao.sql   usuário de replicação + publication
sql/03_operacoes.sql    50 INSERT, 100 UPDATE e 30 DELETE
debezium/connector.json configuração do conector Debezium
outputs/                evidências
```

---

## Como executar

> Comandos válidos no **PowerShell** e no **bash**. Rodar a partir da pasta deste repositório, exceto quando indicado.

### 0. Ambiente Docker

```bash
# na pasta bigdata_docker (cria a rede bigdata_docker_default)
docker compose up -d --no-start --remove-orphans --force-recreate flink-jobmanager flink-taskmanager kafka kafka-connect kafbat-ui postgres pgweb
docker compose start postgres pgweb kafka kafka-connect kafbat-ui flink-jobmanager flink-taskmanager

# na pasta bigdata_datalake_docker
docker compose up -d --no-start --remove-orphans --force-recreate
docker compose start
```

Endereços: KafBat UI <http://localhost:8085> · Flink <http://localhost:8081> · Alarik Console <http://localhost:3000> (alarik/alarik) · pgweb <http://localhost:8084> · Postgres no host `127.0.0.1:5434` (admin/admin).

### 1. Alarik: bucket e chaves

1. No Alarik Web Console, crie o bucket **`datalake`**.
2. Gere uma **Access Key / Secret Key**.
3. Copie `.env.example` para `.env` e preencha `ALARIK_ACCESS_KEY` e `ALARIK_SECRET_KEY`.
   O `.env` está no `.gitignore`: as chaves **não** entram no código nem no repositório.

### 2. Python no host

```bash
python -m venv .venv
# Windows: .venv\Scripts\activate   |   Linux/Mac: source .venv/bin/activate
pip install -r requirements.txt
```

### 3. Etapa 1: tabela e carga com Faker

```bash
docker cp sql postgres:/tmp/sql
docker exec postgres psql -U admin -d bigdata -f /tmp/sql/01_tabela.sql

python gerar_dados.py --linhas 1000 --salvar-sql outputs/carga_inicial.sql
```

Regras de coerência aplicadas no `gerar_dados.py`:
- `dt_cadastro` fica nos últimos 5 anos;
- `dt_ultima_compra` fica entre `dt_cadastro` e agora, ou seja, nunca é anterior ao cadastro;
- cerca de 15% dos clientes têm `qtd_compra = 0`. Para eles, `total_gasto = 0` e `dt_ultima_compra = NULL`, porque nunca compraram;
- `total_gasto` = `qtd_compra` × ticket médio aleatório (R$ 25 a R$ 450).

### 4. Etapa 2: replicação, publication e conector Debezium

```bash
docker exec postgres psql -U admin -d bigdata -f /tmp/sql/02_replicacao.sql
```

Para criar o conector, use **uma** das opções:

- **KafBat UI** → *Kafka Connect* → *Create connector*: nome `clientes-lake-cdc`. Depois cole o conteúdo de `debezium/connector.json`.
- **Linha de comando:**
  ```bash
  curl -X PUT -H "Content-Type: application/json" --data @debezium/connector.json http://localhost:8083/connectors/clientes-lake-cdc/config
  ```
  No PowerShell, use `curl.exe` em vez de `curl`.

Propriedades principais:

| Propriedade | Valor | Motivo |
|---|---|---|
| `plugin.name` | `pgoutput` | Decodificador nativo do PostgreSQL |
| `table.include.list` | `public.clientes_lake` | Monitora só esta tabela |
| `publication.name` / `publication.autocreate.mode` | `dbz_clientes_lake_pub` / `disabled` | Usa a publication criada no `02_replicacao.sql` |
| `snapshot.mode` | `initial` | As linhas que já existem chegam como eventos `r` |
| `decimal.handling.mode` | `string` | Sem isso, o `NUMERIC` chega como bytes em base64 |
| `tombstones.on.delete` | `false` | Evita a mensagem nula depois de cada `DELETE` |

O tópico gerado é **`bigdata.cdc.public.clientes_lake`** (`topic.prefix` + schema + tabela).

### 5. Etapa 3: job PyFlink (bronze)

```bash
docker exec -it flink-jobmanager  pip install boto3
docker exec -it flink-taskmanager pip install boto3

docker cp g1_pipeline.py flink-jobmanager:/opt/flink/g1_pipeline.py
docker exec -it --env-file .env flink-jobmanager flink run -d -py /opt/flink/g1_pipeline.py
```

O `--env-file .env` passa as chaves do Alarik para o processo que submete o job, sem gravá-las no código.
Se a sua versão do Docker não aceitar `--env-file` no `exec`, use `-e ALARIK_ACCESS_KEY=... -e ALARIK_SECRET_KEY=...`.

O que o job faz:
1. **KafkaSource** lê o tópico do Debezium desde o início (`earliest`), no grupo `g1-bronze-clientes-lake`, com checkpoint a cada 30 s.
2. **flat_map** converte cada envelope em uma linha com `op`, `lsn` (de `source.lsn`), `ts_ms`, `id`, `nome_completo`, `dt_cadastro`, `dt_ultima_compra`, `total_gasto` e `qtd_compra`:
   - em `c`, `u` e `r`, os valores vêm de `after`. Em `d`, vêm de `before`, e só o `id` é preenchido;
   - `DATE` chega como dias desde 1970-01-01 e vira `date`;
   - `TIMESTAMP` chega como microssegundos desde a época e vira `timestamp`;
   - `NUMERIC` chega como string e vira `decimal(15,2)`;
   - `dt` é a data de `ts_ms` no fuso `America/Sao_Paulo`.
3. **key_by(dt)** + janela **TumblingProcessingTimeWindows de 30 s** formam o micro-lote.
4. **ProcessWindowFunction** monta a tabela com pyarrow, gera Parquet **snappy** em memória (`io.BytesIO`) e envia com `put_object` para:
   `bronze/cdc/clientes_lake/dt=AAAA-MM-DD/eventos-<epoch_ms>.parquet`.
   Um lote com eventos de datas diferentes gera um arquivo por partição.
5. **print()** funciona como sink terminal. As chaves gravadas aparecem em *Task Managers → Stdout*.

### 6. Etapa 4: silver

```bash
python silver_clientes.py | tee outputs/validacao_silver_carga_inicial.txt
```

O script lista **todos** os objetos de `bronze/cdc/clientes_lake/`, seguindo a paginação do `list_objects_v2` com `ContinuationToken`, e lê tudo em um único DataFrame. Depois:
- ordena por `lsn`, com desempate por `ts_ms`, e fica com o **último evento de cada `id`**;
- descarta os ids cujo último evento é `d`;
- grava as 6 colunas da tabela em Parquet snappy em `silver/clientes_lake/dt=<data de execução>/clientes.parquet`;
- consulta `SELECT COUNT(*), SUM(total_gasto) FROM public.clientes_lake;` e compara com a silver (**OK** ou **DIVERGENTE**).

> No PowerShell, troque `| tee arquivo` por `| Tee-Object arquivo`.

### 7. Etapa 5: operações de teste

Com o job em **RUNNING**:

```bash
python gerar_operacoes.py               # gera sql/03_operacoes.sql (consulta os ids existentes)
docker cp sql/03_operacoes.sql postgres:/tmp/sql/03_operacoes.sql
docker exec postgres psql -U admin -d bigdata -f /tmp/sql/03_operacoes.sql
# (ou: python gerar_operacoes.py --executar   → gera e executa direto)
```

Conteúdo do arquivo: **50 INSERT**, **100 UPDATE** e **30 DELETE**.
- Cada UPDATE registra uma compra: `qtd_compra + 1`, soma em `total_gasto` e atualiza `dt_ultima_compra`.
- Um id é atualizado **5 vezes** e continua existindo.
- Outro id é atualizado **3 vezes** e depois **excluído**.
- Os ids dos dois casos ficam anotados no cabeçalho do SQL.

Espere pelo menos uma janela (30 s) e rode de novo:

```bash
python silver_clientes.py | tee outputs/validacao_silver_apos_operacoes.txt
docker exec postgres psql -U admin -d bigdata -c "SELECT COUNT(*), SUM(total_gasto) FROM public.clientes_lake;"
```

---

## Sobre os dados

**Bronze** guarda um registro por evento CDC, só com acréscimos (append-only):

| coluna | tipo | origem |
|---|---|---|
| op | string | `r` snapshot, `c` insert, `u` update, `d` delete |
| lsn | int64 | `source.lsn`, a posição no WAL usada para ordenar |
| ts_ms | int64 | `ts_ms` do envelope; também define a partição `dt` |
| id | int32 | `after.id`, ou `before.id` em delete |
| nome_completo, dt_cadastro, dt_ultima_compra, total_gasto, qtd_compra | string, date32, timestamp(us), decimal(15,2), int32 | `after` (nulos em delete) |

**Silver** guarda o estado atual da tabela, com as 6 colunas originais e os mesmos tipos. Deve bater com o PostgreSQL em `COUNT(*)` e `SUM(total_gasto)`.

Observações:
- Os eventos do snapshot (`r`) têm todos o mesmo `lsn`, o do início do snapshot. Isso não causa problema: cada id tem um só evento `r`, e qualquer alteração posterior tem `lsn` maior.
- O Debezium usa a PK como chave da mensagem. Assim, todos os eventos de um mesmo id caem na mesma partição do Kafka e chegam em ordem.
- Se o job for reiniciado, ele relê o tópico desde o início e alguns eventos são gravados de novo na bronze. A silver não é afetada, porque a deduplicação por `id` + maior `lsn` torna o resultado idempotente.

## Evidências (`outputs/`)

| Evidência pedida | Arquivo(s) |
|---|---|
| KafBat UI: sequência de imagens com mensagens `r`, `c`, `u` e `d` chegando no tópico | `kafbat_mensagens_1_op_r.png`, `kafbat_mensagens_2_op_c.png`, `kafbat_mensagens_3_op_u.png`, `kafbat_mensagens_4_op_d.png` |
| KafBat UI: JSON das configurações do conector Debezium (Kafka Connect) | `kafbat_conector_config_json.png`, `kafbat_conector_running.png`, `kafka_connect_config.json`, `kafka_connect_status.json` |
| Flink Dashboard: PNG mostrando o job rodando (RUNNING) | `flink_job_running.png`, `flink_list.txt` |
| Alarik Web Console: sequência de imagens dos objetos nas camadas bronze (partições `dt=`) e silver | `alarik_1_bucket_datalake.png`, `alarik_2_bronze_particoes_dt.png`, `alarik_3_bronze_arquivos_parquet.png`, `alarik_4_silver_clientes_parquet.png` |
| PostgreSQL: SQL de criação da tabela, replicação/publication, carga e operações (Etapa 5) | `sql/01_tabela.sql`, `sql/02_replicacao.sql`, `outputs/carga_inicial.sql`, `sql/03_operacoes.sql` |
| Validação: saída do `silver_clientes.py` e da consulta de contagem/soma no PostgreSQL | `validacao_silver_carga_inicial.txt`, `validacao_silver_apos_operacoes.txt` |

### Resultado da execução (14/12/2026)

| Momento | Eventos na bronze | COUNT silver = PostgreSQL | SUM(total_gasto) silver = PostgreSQL |
|---|---|---|---|
| Carga inicial (snapshot) | 1000 (`r`) | 1000 | 6298375.30 |
| Após a Etapa 5 | 1180 (`r` 1000, `c` 50, `u` 100, `d` 30) | 1020 | 6477331.32 |

A Etapa 5 foi executada com o job em RUNNING. O `gerar_operacoes.py --executar` rodou, um por um, os mesmos 180 comandos gravados em `sql/03_operacoes.sql` (saída em `outputs/execucao_operacoes.txt`). Nela, o id **414** foi atualizado 5 vezes e o id **527** foi atualizado 3 vezes e depois excluído. A silver tem 1020 linhas: 1000 + 50 inserções − 30 exclusões.
