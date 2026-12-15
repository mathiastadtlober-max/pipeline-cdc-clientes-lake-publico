-- Etapa 2 — Usuário de replicação e publication para o Debezium (pgoutput)
-- Executar como admin no banco "bigdata".
-- Pré-requisito: o Postgres do ambiente já sobe com wal_level=logical.

-- 1) Usuário com permissão de replicação (usado pelo conector Debezium)
--    Senha de laboratório (ambiente local); troque se for usar em outro contexto.
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'replicator') THEN
        CREATE ROLE replicator WITH LOGIN REPLICATION PASSWORD 'replpass';
    END IF;
END
$$;

-- 2) Permissões de leitura (necessárias para o snapshot inicial)
GRANT CONNECT ON DATABASE bigdata TO replicator;
GRANT USAGE  ON SCHEMA public TO replicator;
GRANT SELECT ON public.clientes_lake TO replicator;

-- 3) Publication só com a tabela monitorada
--    (o conector usa publication.autocreate.mode = disabled)
DROP PUBLICATION IF EXISTS dbz_clientes_lake_pub;
CREATE PUBLICATION dbz_clientes_lake_pub FOR TABLE public.clientes_lake;

-- Conferência
SELECT * FROM pg_publication WHERE pubname = 'dbz_clientes_lake_pub';
SELECT * FROM pg_publication_tables WHERE pubname = 'dbz_clientes_lake_pub';

-- Depois de criar o conector, o slot aparece aqui:
-- SELECT slot_name, plugin, active FROM pg_replication_slots;
