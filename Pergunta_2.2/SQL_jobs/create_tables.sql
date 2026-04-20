

CREATE TABLE IF NOT EXISTS `gold.dim_subsistema`(
  id_subsistema STRING  NOT NULL,
  nom_subsistema STRING  OPTIONS(description="Nome do subsistema: NORTE, SUL, NORDESTE, SUDESTE"),
)
CLUSTER BY id_subsistema;

CREATE TABLE IF NOT EXISTS `gold.dim_estado`(
  id_estado STRING NOT NULL,
  nom_estado STRING
)
CLUSTER BY id_estado;

-- cod_modalidadeoperacao;nom_tipousina;nom_tipocombustivel;nom_usina;id_ons
CREATE TABLE IF NOT EXISTS `gold.dim_usina`( 
  id_ons STRING NOT NULL,
  nom_usina STRING,
  nom_tipousina STRING,
  nom_tipocombustivel STRING,
  cod_modalidadeoperacao STRING,
)
CLUSTER BY nom_tipousina;




CREATE TABLE IF NOT EXISTS `gold.usina_fact`( 

  din_instante TIMESTAMP NOT NULL,

  -- FKs das dimesoes
  id_subsistema  STRING  NOT NULL,
  id_estado STRING ,
  nom_usina STRING,

  ceg STRING,
  id_ons STRING,
  val_geracao FLOAT64,

   -- Metadados
  _ingested_at TIMESTAMP OPTIONS(description="Timestamp de ingestão"),
  _source STRING 

);

CREATE TABLE IF NOT EXISTS `gold.carga_fact`( 

  din_instante TIMESTAMP NOT NULL,

  -- FK da dimesao
  id_subsistema  STRING  NOT NULL,
  
  val_cargaenergiamwmed FLOAT64,
  
   -- Metadados
  _ingested_at TIMESTAMP OPTIONS(description="Timestamp de ingestão"),
  _source STRING 

)