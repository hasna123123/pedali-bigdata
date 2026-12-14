


```powershell
docker compose down
docker pull jupyter/pyspark-notebook:spark-3.5.0
docker pull apache/kafka:3.7.0
docker compose -f docker-compose.dockerhub.yml up -d
docker compose -f docker-compose.dockerhub.yml ps
```


# Télécharger les images une par une (reprise automatique si la connexion coupe)
$images = @("apache/kafka:3.7.0","quay.io/minio/minio:latest","quay.io/jupyter/pyspark-notebook:spark-3.5.3")
foreach ($img in $images) { $ok=$false
  for ($i=1; $i -le 10 -and -not $ok; $i++) { docker pull $img; if ($LASTEXITCODE -eq 0) {$ok=$true} else {Start-Sleep 5} } }

docker compose up -d
docker compose ps
docker logs kafka-init
```
**Résultat attendu** : 6 conteneurs `running` ; `kafka-init` affiche `PartitionCount: 3`.
- http://localhost:8080 → **Alive Workers: 2**   📸
- http://localhost:9001 (minioadmin / minioadmin) → **Buckets → Create Bucket → `lake`**   📸

---------------------------------------------------------------------------------------------------
## PHASE 1 — Données (historique 50 000 trajets)
```powershell
docker exec -it jupyter pip install kafka-python
docker exec -it jupyter python /home/jovyan/data/producer.py --help
docker exec -it jupyter python /home/jovyan/data/producer.py --mode file --n 50000
dir data
```
Dans MinIO (http://localhost:9001 → lake → *Create new path*) puis **Upload** :
- `data\trips_history.jsonl` → `lake/bronze/history/`
- `data\stations.json`      → `lake/reference/`                                          📸

---------------------------------------------------------------------------------------------------
## PHASE 2 — JALON 1 (Parties 1-3) — http://localhost:8888 (token `pedali`) → dossier `work/`
| Notebook | Résultat attendu | Captures |
|---|---|---|
| `01_cluster_setup` | Spark 3.5.3, master `spark://spark-master:7077`, 4 cœurs, somme 500000500000 | sortie + :8080 avec l'application |
| `02_rdd_batch` | CA par ville, durée moyenne ville×véhicule, top 5 stations, lineage, nb de doublons | http://localhost:4040 → Jobs → DAG ; Stages |
| `03_dataframes` | CA **identique** à 02 ; stations = 400 ; Silver Parquet partitionné ; `explain(True)` avec `BroadcastHashJoin` | explain, Spark UI SQL, MinIO `silver/trips_history/city=...` |

Preuves MinIO : `.\scripts\proofs.ps1` (télécharge mc.exe, affiche `mc ls --recursive`).
Rapport : suivre `report\PLAN_RAPPORT.md` (Parties 1-3). **Rendu le 22/11/2026.**

---------------------------------------------------------------------------------------------------
## PHASE 3 — Partie 4 (streaming)
Terminal A (laisser tourner) :
```powershell
docker exec -it jupyter python /home/jovyan/data/producer.py --mode kafka --rate 20
```
Terminal B (voir les micro-batchs) :
```powershell
docker logs -f jupyter 2>&1 | Select-String "Batch:" -Context 0,14
```
Notebook `04_streaming_kafka` → lancer les cellules dans l'ordre.
**Attendu** : console avec Batch 0, 1, 2… ; fichiers JSON dans `lake/bronze/trips_raw/` ; compteurs `complete` qui augmentent ; `lastProgress["eventTime"]["watermark"]` ; « événements sous le watermark : N ».   📸
Fin : dernière cellule (arrête les flux) + *Shut Down Kernel*. Arrêter aussi le producteur (Ctrl+C).

---------------------------------------------------------------------------------------------------
## PHASE 4 — Partie 5 (pipeline de production)
```powershell
.\scripts\reset_kafka.ps1                    # topic neuf (producteur arrêté)
docker exec -it jupyter python /home/jovyan/data/producer.py --mode kafka --rate 20    # terminal A, laisser tourner
```
Notebook `05_pipeline_production` : mettre `RESET = True`, exécuter jusqu'au démarrage des requêtes, puis **laisser tourner 25-30 min**.
**Attendu** : Silver `lake/silver/trips_clean/city=…/date=…` ; table Gold Delta lisible ; `DESCRIBE HISTORY` ; tables sliding et sessions.   📸
Reprise : cellules 6.a → 6.c (arrêt Silver, 2 min, redémarrage). **Attendu** : `startOffset` = offsets d'avant l'arrêt ; « Perte : AUCUNE » ; doublons = 0.   📸
Preuves Kafka (créer d'abord le groupe `pedali-demo`, commande dans le notebook), puis :
```powershell
.\scripts\proofs.ps1
```
📸 `kafka-consumer-groups --describe`, `mc ls --recursive` (Bronze + Silver + Gold). Dernière cellule du notebook (stop) + *Shut Down Kernel*, Ctrl+C sur le producteur.

---------------------------------------------------------------------------------------------------
## PHASE 5 — Partie 6 (graphes)
```powershell
docker exec -it jupyter pip install graphframes
```
1. Notebook `06_graphframes` (tout exécuter) → **Attendu** : sommets/arêtes par ville, 0 arête orpheline, allers-retours, boucles de 3, seuils affichés, liste des camions de rééquilibrage, scénarios retrouvés, figures dans `notebooks\figures\`.   📸
   Puis *Shut Down Kernel*.
2. GraphX (Scala) :
```powershell
.\scripts\run_graphx.ps1
```
   **Attendu** : PageRank top 10, composantes connexes (≈ 1 par ville), distances vers 2 gares, `[TIMING]` ; écriture dans `lake/gold/graph_analysis/`.   📸
3. Notebook `07_comparaison_graphx_graphframes` → écarts PageRank, degrés, temps.   📸

---------------------------------------------------------------------------------------------------
## PHASE 6 — Livraison
```powershell
git add .
git commit -m "Projet Pedali complet"
git remote add origin https://github.com/TON_USER/pedali-bigdata.git
git branch -M main
git push -u origin main
```
- Déposer les captures dans `report\captures\` (noms : `01_master_ui.png`, `02_minio_bucket.png`, …).
- Rapport PDF (10 pages max) d'après `report\PLAN_RAPPORT.md`.
- Soutenance : démo streaming + graphes, chacun doit savoir expliquer **tout** le pipeline.

---------------------------------------------------------------------------------------------------
## Dépannage express
| Symptôme | Solution |
|---|---|
| « Initial job has not accepted any resources » | Un autre kernel Spark est actif → *Shut Down Kernel* |
| Workers absents (:8080) | `docker compose restart spark-worker-1 spark-worker-2` |
| `unexpected EOF` au téléchargement | Relancer le bloc `docker pull` de la PHASE 0 |
| `import graphframes` échoue | `pip install graphframes` dans le conteneur + *Kernel → Restart* |
| Champs de stations.json différents | Modifier `notebooks\schemas.py` + *Restart* |
| Tout recommencer | `docker compose down -v` puis `docker compose up -d` |
