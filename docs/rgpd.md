# Gouvernance, sécurité et conformité RGPD

## Registre du traitement (art. 30)
| Élément | Contenu |
|---|---|
| Finalité | Prévention et détection de la fraude aux moyens de paiement |
| Base légale | Intérêt légitime / obligation légale de la banque (art. 6.1.c et 6.1.f) |
| Personnes concernées | Clients porteurs de carte |
| Données | Identité (nom, email, téléphone, IBAN, date de naissance), transactions, géolocalisation approximative, identifiant d'appareil |
| Destinataires | Équipe fraude (dashboard), data scientists (données pseudonymisées uniquement) |
| Durées de conservation | Bronze 90 j · Silver/Gold détaillé 13 mois · agrégats anonymes 5 ans · quarantaine 30 j |

> Les données de ce projet sont **synthétiques** (Faker) : aucune personne réelle.
> Le Maroc applique en plus la loi 09-08 (CNDP), aux principes proches du RGPD.

## Mesures techniques
| Principe | Implémentation |
|---|---|
| Minimisation | Silver clients : suppression nom, prénom, email, téléphone, IBAN ; date de naissance → tranche d'âge ; coordonnées arrondies à 0,01° (~1 km) |
| Pseudonymisation | `customer_id`, `card_id` → SHA-256 salé (`PSEUDO_SALT`, hors dépôt). Gold/BI ne voient que des pseudonymes |
| Limitation de conservation | `governance/rgpd_retention.py` (tâche Airflow) : DELETE au-delà de la rétention + VACUUM |
| Droit à l'effacement | `governance/rgpd_erasure.py --customer-id N` : DELETE source (propagé en CDC) + Bronze/Silver/Gold + VACUUM 0 h + journal |
| Moindre privilège | Rôles Postgres `debezium` (réplication), `etl_writer` (écriture serving), `bi_reader` (lecture seule) ; Superset/Grafana utilisent `bi_reader` |
| Secrets | `.env` hors Git (`.env.example` fourni) |
| Traçabilité | Historique Delta (time travel), lignage dans le catalogue, résultats GE et métriques ML historisés |

## Catalogue de métadonnées
`governance/catalog.yaml` (métier) + `generate_catalog.py` (technique) :
propriétaire, classification, colonnes personnelles, rétention, lignage, schéma, volumétrie et version Delta.
Publié dans `governance.data_catalog` (Superset), en TBLPROPERTIES Delta et en `data_catalog.md`.
Évolution possible : OpenMetadata / DataHub (ingestion automatique du lignage Spark).

## En production (non déployé en local)
TLS + SASL/SCRAM sur Kafka, ACL par topic, chiffrement au repos (MinIO/S3 SSE), SSO sur Superset/Grafana, coffre de secrets (Vault).
