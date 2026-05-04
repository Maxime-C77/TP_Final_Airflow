# Robustesse & contrôle qualité

Contrôle qualité — 5 dimensions

Structure : 4 champs obligatoires présents : base, cible, taux, date
Complétude : Aucun champ clé NULL — rejet immédiat si valeur manquante
Cohérence : Taux strictement positif et inférieur à 1 000 000
Fraîcheur : Date dans la fenêtre configurable (défaut 120h — couvre week-ends et jours fériés)
Unicité : Absence de doublon (base + cible + date) vérifié en base avant insertion

Choix de robustesse

Retries	: 3 tentatives par tâche avec backoff exponentiel (1 → 2 → 4 min) pour absorber les instabilités réseau ou API.
Timeouts : Calibrés par tâche : 2 min (fetch API), 5 min (QC + insertion), 3 min (export MinIO). Évite les exécutions bloquées indéfiniment.
Idempotence : Contrainte UNIQUE (base, cible, date) + ON CONFLICT DO NOTHING : plusieurs exécutions sur la même date ne créent pas de doublons.
Traçabilité :Toute ligne rejetée est archivée dans exchange_rates_cemetery avec son motif détaillé. Les exécutions sont journalisées dans pipeline_logs.

Les lignes valides sont insérées dans forex.exchange_rates. Les lignes invalides sont archivées dans forex.exchange_rates_cemetery avec leur motif de rejet pour audit.