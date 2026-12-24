# Minigo

<p align="center">
  <img src="../Minigo-Distributed-Storage-Logo.png" alt="Minigo - Distributed Object Storage" width="600">
</p>

**Minigo** est un système distribué de stockage d’objets écrit en Go. Il sépare la coordination du stockage des données : le Coordinator gère les nœuds de stockage et les réservations, tandis que les Storage Nodes fournissent la capacité nécessaire au stockage des objets.

> Minigo est un projet indépendant. Ce n’est pas le serveur MinIO.

[English](../../README.md) · [فارسی](fa.md) · [Deutsch](de.md) · [Español](es.md) · [Français](fr.md) · [简体中文](zh.md) · [Русский](ru.md) · [日本語](ja.md)

## Présentation

Minigo comprend actuellement trois services exécutables :

- **Coordinator** — gère l’enregistrement des nœuds, leur état, leur capacité et les réservations de stockage.
- **Storage Node** — stocke localement les données des objets et communique son état et sa capacité au Coordinator.
- **Web API** — expose l’API HTTP des objets et communique avec le Coordinator.

Le dépôt contient des scripts PowerShell pour démarrer et arrêter les services, lancer les tests, formater le code Go et téléverser ou télécharger des objets.

## Fonctionnalités

- Processus distincts pour le Coordinator, le Storage Node et la Web API.
- Enregistrement des nœuds et suivi de leur état par heartbeat.
- Réservations tenant compte de la capacité, avec clé d’objet, taille en octets et nombre de répliques demandés.
- Expiration et annulation des réservations.
- Téléversement et téléchargement HTTP via la Web API.
- Stockage des objets sur disque avec métadonnées.
- Scripts PowerShell pour le développement local et le transfert de fichiers.

## Architecture

```text
       Client / Application
                |
                v
           +----------+
           | Web API  |
           |  :18080  |
           +----------+
                |
                v
           +-------------+
           | Coordinator |
           |   :19000    |
           | Nœuds       |
           | Heartbeats  |
           | Réservations|
           | Index objets|
           +-------------+
                |
       coordination du stockage
                |
                v
           +-------------+
           | Storage Node|
           |   :19001    |
           | Données     |
           | Disque local|
           +-------------+
```

Le script `scripts/run.ps1` démarre un Coordinator local, un Storage Node (`node-1`) et la Web API. Pour ajouter des nœuds, configurez des identifiants, ports, adresses et répertoires de données uniques.

## Prérequis

- La version de Go indiquée dans [`go.mod`](../../go.mod) (le projet a été développé avec Go 1.26.4).
- Windows PowerShell pour les scripts `.ps1`.
- Windows pour le flux de démarrage/arrêt fourni. Le code Go peut inclure des éléments propres à certaines plateformes, mais ces scripts utilisent des commandes et API Windows.

## Démarrage rapide (Windows / PowerShell)

```powershell
git clone https://github.com/daniyelford/minigo.git
cd minigo
go mod download
```

### Démarrer Minigo

Depuis la racine du dépôt :

```powershell
.\scripts\run.ps1
```

Le script :

1. Crée les répertoires de données configurés s’ils n’existent pas.
2. Vérifie si les services répondent déjà avant de les démarrer.
3. Démarre le Coordinator si nécessaire et attend son endpoint de santé.
4. Démarre le Storage Node si nécessaire et attend son endpoint de santé.
5. Attend que `node-1` soit enregistré avec l’état `online` dans la liste des nœuds.
6. Démarre la Web API si nécessaire et vérifie qu’elle est prête.
7. Affiche les adresses des services et les informations de capacité des nœuds enregistrés.

Les services sont lancés dans des processus PowerShell séparés et masqués.

### Adresses des services

| Service | Adresse |
|---|---|
| Coordinator | `http://localhost:19000` |
| Storage Node | `http://localhost:19001` |
| Web API | `http://localhost:18080` |

L’identifiant de nœud par défaut est `node-1`. Les données du Coordinator sont stockées dans `data/coordinator` et celles du nœud dans `data/nodes/node-1`.

### Arrêter Minigo

```powershell
.\scripts\stop.ps1
```

Le script d’arrêt vérifie les processus à l’écoute sur les ports `19000`, `19001` et `18080`. Il arrête uniquement les processus dont la ligne de commande correspond aux motifs associés à Minigo. Les applications sans rapport utilisant ces ports sont ignorées.

> **Remarque :** les scripts de démarrage et d’arrêt sont destinés à Windows PowerShell et ne sont pas prévus pour fonctionner tels quels sous Linux ou macOS.

## API HTTP

### Vérifications de santé

```powershell
Invoke-RestMethod http://localhost:19000/health
Invoke-RestMethod http://localhost:19001/health
Invoke-RestMethod http://localhost:18080/health
```

### Lister les nœuds

```powershell
Invoke-RestMethod http://localhost:19000/nodes |
    ConvertTo-Json -Depth 10
```

La réponse contient notamment l’identifiant, l’adresse, le répertoire de données, les capacités totale et libre, les capacités réservée et engagée, l’état et les horodatages des heartbeats.

### Créer une réservation

```powershell
$body = @{
    object_key     = "integration-test/reservation.bin"
    required_bytes = 1048576
    replicas       = 1
} | ConvertTo-Json

$reservation = Invoke-RestMethod `
    -Uri http://localhost:19000/reservations `
    -Method Post `
    -ContentType "application/json" `
    -Body $body

$reservation | ConvertTo-Json -Depth 10
```

La réponse contient la réservation et les nœuds sélectionnés. Une réservation nouvellement créée possède l’état `pending` et une date d’expiration.

### Annuler une réservation

```powershell
$reservationId = $reservation.reservation.id

Invoke-RestMethod `
    -Uri "http://localhost:19000/reservations/$reservationId" `
    -Method Delete
```

Vérifiez à nouveau la capacité :

```powershell
Invoke-RestMethod http://localhost:19000/nodes |
    ConvertTo-Json -Depth 10
```

Après traitement de l’annulation, la capacité réservée est libérée et `reserved_bytes` est mis à jour.

## Téléversement et téléchargement

Assurez-vous que `sample-upload.txt` existe à la racine du dépôt.

### Téléverser un objet

```powershell
.\scripts\upload.ps1 `
    -File ".\sample-upload.txt" `
    -Key "integration-test/download-test.txt"
```

### Télécharger un objet

```powershell
.\scripts\download.ps1 `
    -Key "integration-test/download-test.txt" `
    -Output ".\data\downloads\download-test.txt"
```

Vérifiez le contenu :

```powershell
Get-Content .\data\downloads\download-test.txt
```

### Utiliser directement la Web API

Route de téléversement :

```text
PUT http://localhost:18080/objects/{object-key}
```

Exemple avec `curl.exe` :

```powershell
curl.exe -X PUT `
    --data-binary "@sample-upload.txt" `
    "http://localhost:18080/objects/integration-test/direct-upload.txt"
```

La récupération d’un objet utilise la route correspondante :

```text
GET http://localhost:18080/objects/{object-key}
```

## Scripts de développement

À exécuter depuis la racine du dépôt :

| Script | Fonction |
|---|---|
| `.\scripts\run.ps1` | Démarrer Coordinator, Storage Node et Web API |
| `.\scripts\stop.ps1` | Arrêter les processus Minigo sur les ports des services |
| `.\scripts\test.ps1` | Exécuter le workflow de tests du projet |
| `.\scripts\format.ps1` | Formater les fichiers Go |
| `.\scripts\upload.ps1` | Téléverser un fichier local |
| `.\scripts\download.ps1` | Télécharger un objet |

Vous pouvez également lancer directement la suite de tests Go :

```powershell
go test ./...
```

## Structure du projet

```text
minigo/
├── cmd/
│   ├── coordinator/
│   ├── storage-node/
│   └── web-api/
├── internal/
│   ├── clients/
│   ├── coordinator/
│   ├── disk/
│   ├── node/
│   ├── services/
│   └── web/
├── pkg/
│   └── storage/
├── scripts/
│   ├── download.ps1
│   ├── format.ps1
│   ├── run.ps1
│   ├── stop.ps1
│   ├── test.ps1
│   └── upload.ps1
├── tests/
├── go.mod
└── README.md
```

<p align="center">
  <img src="../minigo.webp" alt="Minigo - Distributed Object Storage" width="600">
</p>

## Feuille de route

La feuille de route évoluera avec le projet. Les pistes possibles comprennent des tests d’intégration multi-nœuds plus étendus, l’observabilité opérationnelle et une documentation de déploiement enrichie.

## Contribution

Les signalements de bugs, suggestions et pull requests sont les bienvenus. Pour les changements importants, veuillez d’abord ouvrir une issue afin d’en discuter.

## Licence

Aucune licence n’est actuellement indiquée dans ce dépôt. Jusqu’à l’ajout d’une licence, tous les droits sont réservés par le titulaire des droits.
