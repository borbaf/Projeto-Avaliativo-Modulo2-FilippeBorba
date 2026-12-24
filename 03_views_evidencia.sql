-- =============================================================================
-- 03_views_evidencia.sql
-- Aggregate layer exposed as versioned views.
-- Execution: psql -U postgres -d pncp_controladoria -f 03_views_evidencia.sql
-- =============================================================================

CREATE OR REPLACE VIEW controladoria.vw_contagens AS
SELECT 'dim_tempo'            AS tabela, count(*) AS linhas FROM controladoria.dim_tempo
UNION ALL SELECT 'dim_orgao',            count(*) FROM controladoria.dim_orgao
UNION ALL SELECT 'dim_fornecedor',       count(*) FROM controladoria.dim_fornecedor
UNION ALL SELECT 'dim_modalidade',       count(*) FROM controladoria.dim_modalidade
UNION ALL SELECT 'dim_localidade',       count(*) FROM controladoria.dim_localidade
UNION ALL SELECT 'dim_item',             count(*) FROM controladoria.dim_item
UNION ALL SELECT 'dim_compra',           count(*) FROM controladoria.dim_compra
UNION ALL SELECT 'fato_item_contratado', count(*) FROM controladoria.fato_item_contratado
ORDER BY 1;

CREATE OR REPLACE VIEW controladoria.vw_qualidade AS
SELECT origem_valor_total,
       flag_divergencia_valor,
       flag_resultado_cancelado,
       count(*)                    AS linhas,
       sum(valor_total_homologado) AS valor_total
FROM controladoria.fato_item_contratado
GROUP BY 1, 2, 3;

CREATE OR REPLACE VIEW controladoria.vw_preco_referencia AS
SELECT i.descricao,
       i.unidade_medida,
       t.ano_mes,
       count(*)                                    AS qtd_resultados,
       round(avg(f.valor_unitario_homologado), 4)  AS preco_medio_unitario,
       min(f.valor_unitario_homologado)            AS preco_minimo,
       max(f.valor_unitario_homologado)            AS preco_maximo
FROM controladoria.fato_item_contratado f
JOIN controladoria.dim_item  i ON i.sk_item  = f.sk_item
LEFT JOIN controladoria.dim_tempo t ON t.sk_tempo = f.sk_tempo
WHERE f.flag_item_comparavel IS TRUE
  AND f.flag_resultado_cancelado IS FALSE
GROUP BY i.descricao, i.unidade_medida, t.ano_mes;