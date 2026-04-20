
MERGE `gold.dim_estado` AS target
USING (
  SELECT 
    id_estado,
    nom_estado
  FROM `dataset_ons_qr.geracao_usina`
) AS source
ON source.id_estado = target.id_estado
WHEN NOT MATCHED THEN 
INSERT(id_estado, nom_estado)
VALUES(source.id_estado, source.nom_estado);

MERGE `gold.dim_subsistema` AS target
USING (
  SELECT 
    id_subsistema,
    nom_subsistema
  FROM `dataset_ons_qr.geracao_usina`
) AS source
ON source.id_subsistema = target.id_subsistema
WHEN NOT MATCHED THEN 
INSERT(id_subsistema, nom_subsistema)
VALUES(source.id_subsistema, source.nom_subsistema);


MERGE `gold.dim_usina` AS target
USING (
  SELECT 
    id_ons,
    nom_usina,
    nom_tipousina,
    nom_tipocombustivel,
    cod_modalidadeoperacao
  FROM `dataset_ons_qr.geracao_usina`
) AS source
ON source.nom_tipousina = target.nom_tipousina
WHEN NOT MATCHED THEN 
INSERT(
    id_ons,
    nom_usina,
    nom_tipousina,
    nom_tipocombustivel,
    cod_modalidadeoperacao
)
VALUES(
    source.id_ons,
    source.nom_usina,
    source.nom_tipousina,
    source.nom_tipocombustivel,
    source.cod_modalidadeoperacao
);