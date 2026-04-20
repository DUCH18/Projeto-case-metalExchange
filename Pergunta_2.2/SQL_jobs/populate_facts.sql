MERGE `gold.usina_fact` AS target
USING (
  SELECT
    s.din_instante,
    s.id_estado,
    s.id_subsistema,
    s.nom_usina,
    s.id_ons,
    s.val_geracao,
    s._ingested_at,
    s._source

  FROM `dataset_ons_qr.geracao_usina` s

) AS source
ON source.din_instante = target.din_instante 
AND source.id_ons = target.id_ons
WHEN NOT MATCHED THEN 
INSERT(
    din_instante,
    id_estado,
    id_subsistema,
    nom_usina,
    id_ons,
    val_geracao,
    _ingested_at,
    _source
)
VALUES(
    source.din_instante,
    source.id_estado,
    source.id_subsistema,
    source.nom_usina,
    source.id_ons,
    source.val_geracao,
    source._ingested_at,
    source._source
);
MERGE `gold.carga_fact` AS target
USING (
    SELECT
        s.din_instante,
        s.id_subsistema,
        s.val_cargaenergiamwmed,
        s._ingested_at,
        s._source
    FROM `dataset_ons_qr.t1` s
    WHERE DATE(s.din_instante) = @execution_date   -- parâmetro do Airflow
) AS source
ON  target.din_instante = source.din_instante
AND target.id_subsistema = source.id_subsistema
WHEN MATCHED THEN UPDATE SET
    val_cargaenergiamwmed  = source.val_cargaenergiamwmed,
    _ingested_at = source._ingested_at
 
WHEN NOT MATCHED THEN INSERT (
    din_instante,id_subsistema, 
    val_cargaenergiamwmed, 
    _ingested_at, 
    _source
)
VALUES (
  source.din_instante,
  source.id_subsistema, 
  source.val_cargaenergiamwmed, 
  source._ingested_at, 
  source._source
    
);






