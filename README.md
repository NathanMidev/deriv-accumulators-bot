# Deriv Accumulators Bot (Python / Asyncio)

Bot de trading automatisé en Python (`asyncio` + `websockets`) pour les contrats **Accumulators (`ACCU`)** via l'API officielle **Deriv Options API** (`REST + WebSocket OTP`).

> **Avertissement quantitatif et financier (important) :**
> Ce projet est fourni à des fins **éducatives et expérimentales uniquement**.
> Les indices synthétiques Deriv (`1HZ10V`, Volatility 10/25/50/75/100) sont générés par un générateur aléatoire sans mémoire avec une marge intégrée défavorable au trader (espérance mathématique négative sur le long terme). **Testez toujours en compte démo (`--mode demo`, activé par défaut)** et ne risquez jamais d'argent que vous ne pouvez pas vous permettre de perdre.

---

## Fonctionnalités

- **Mode Démo par défaut** (`--mode demo`), avec vérification stricte du compte virtuel et du chemin WebSocket `/ws/demo` avant tout ordre.
- **Mise strictement fixe** (`1,00 USD` par défaut, **aucune martingale**).
- **Clôture serveur exacte** via `limit_order: {"take_profit": ...}` directement dans la `proposal` (évite les retards réseau liés à un `sell` manuel).
- **Résilience WebSocket :** `ping_interval=10`, reconnexion automatique avec nouvel OTP, et **réconciliation automatique** de tout contrat interrompu par une micro-coupure.
- **Gestion du risque automatique :** arrêt sur objectif atteint, capital insuffisant (`< 1,00 USD`), 3 erreurs API consécutives ou durée maximale (`3 h`).
- **Journalisation complète :** logs en temps réel (chaque entrée `BUY` et chaque résultat `WIN`/`KO`), export CSV horodaté et résumé JSON en fin de session.

---

## Structure du projet

```text
deriv-accumulators-bot/
├── .python-version          # Version Python gérée par pyenv (3.11.9)
├── .env.example             # Modèle de configuration (sans clés)
├── .gitignore               # Protège .env, logs/ et venv/
├── requirements.txt         # Dépendances Python
├── README.md
└── bot/
    ├── config.py            # Chargement des variables d'environnement (.env)
    ├── deriv_client.py      # Client REST/WebSocket asynchrone (OTP, ping, reconnexion)
    ├── strategy.py          # Validation du flux ticks & symétrie des barrières
    ├── executor.py          # Exécution 1 position à la fois + réconciliation
    ├── risk.py              # Suivi du solde & conditions d'arrêt
    ├── logger_csv.py        # Logs console/fichier + export CSV
    ├── main.py              # Point d'entrée principal (session unique)
    └── run_periods_demo.py  # Runner démo par tranches / périodes
```

---

## 1. Installation avec `pyenv`

Le fichier `.python-version` (`3.11.9`) est inclus à la racine du dépôt pour une configuration reproductible avec `pyenv` (ou `pyenv-win` sur Windows).

### macOS / Linux (`pyenv`)
```bash
# Installer Python 3.11.9 si nécessaire
pyenv install -s 3.11.9
pyenv local 3.11.9

# Créer et activer l'environnement virtuel
python -m venv .venv
source .venv/bin/activate

# Installer les dépendances
pip install -r requirements.txt
```

### Windows (`pyenv-win` + PowerShell)
```powershell
# Installer Python 3.11.9 si nécessaire
pyenv install 3.11.9
pyenv local 3.11.9

# Créer et activer l'environnement virtuel
python -m venv .venv
.\.venv\Scripts\Activate.ps1

# Installer les dépendances
pip install -r requirements.txt
```

---

## 2. Obtenir vos propres clés API Deriv (`DERIV_TOKEN`, `DERIV_APP_ID` et Account ID)

Le dépôt **ne contient aucune clé API**. Chaque utilisateur doit créer ses propres identifiants :

### Étape A — Obtenir votre `DERIV_APP_ID`
1. Rendez-vous sur le portail développeur officiel Deriv : **https://api.deriv.com/** (ou **https://developers.deriv.com/**).
2. Connectez-vous avec votre compte Deriv et allez dans **App Registration / Dashboard**.
3. Créez une nouvelle application (donnez-lui un nom, ex. `my-accu-bot`, et choisissez les scopes nécessaires : `Read`, `Trade`).
4. Notez l'**Application ID** numérique généré (`DERIV_APP_ID`).

### Étape B — Créer votre token API (`DERIV_TOKEN`)
1. Connectez-vous sur **https://app.deriv.com/**.
2. Allez dans **Paramètres du compte (Account Settings) → API Token** (ou **Personal Access Token** selon votre interface Deriv Options API).
3. Cochez les permissions **Read** et **Trade** *(évitez `Admin` et `Payments` par sécurité)*.
4. Créez le token et copiez-le immédiatement (il ne sera plus affiché ensuite).

### Étape C — Trouver votre `DERIV_DEMO_ACCOUNT_ID`
- Dans votre espace Deriv (en haut à droite, sélecteur de compte Démo), relevez l'identifiant de votre compte virtuel (format `DOT...` sur la nouvelle Options API ou `VRTC...` sur l'ancienne).
- Vous pouvez aussi lister vos comptes via l'endpoint REST officiel :
  `GET https://api.derivws.com/trading/v1/options/accounts` (avec en-têtes `Authorization: Bearer <DERIV_TOKEN>` et `Deriv-App-ID: <DERIV_APP_ID>`).

### Étape D — Configurer le fichier `.env`
Copiez `.env.example` vers `.env` à la racine du projet :

```bash
cp .env.example .env
```

Puis éditez `.env` avec vos propres valeurs :

```env
DERIV_TOKEN=votre_token_deriv_ici
DERIV_APP_ID=votre_app_id_ici
DERIV_API_BASE_URL=https://api.derivws.com
DERIV_DEMO_ACCOUNT_ID=DOTxxxxxxxx
DERIV_REAL_ACCOUNT_ID=ROTxxxxxxxx
```

> **Sécurité :** `.env` est listé dans `.gitignore` afin de ne jamais être envoyé sur GitHub. Ne publiez jamais votre token API dans un commit ou une capture d'écran.

---

## 3. Lancer le bot

### Test rapide d'un seul trade en démo (recommandé en premier)
```bash
python bot/main.py --mode demo --max-trades 1
```

### Session complète en compte démo
```bash
# Exemple : 1HZ10V, growth rate 3%, 2 ticks, capital suivi 4.00 USD, objectif +3.00 USD
python bot/main.py --mode demo --growth-rate 0.03 --target-ticks 2 --initial-balance 4.00 --target-gain 3.00
```

### Options CLI disponibles (`bot/main.py`)
| Option | Défaut | Description |
| :--- | :---: | :--- |
| `--mode` | `demo` | `demo` (virtuel) ou `real` (compte réel, opt-in explicite) |
| `--growth-rate` | `0.03` | Taux de croissance Accumulator (`0.01` à `0.05`) |
| `--target-ticks` | `2` | Nombre de ticks ciblés (`1` ou `2`) |
| `--initial-balance` | `4.00` | Capital suivi en USD (en mode `real`, lit automatiquement le solde réel) |
| `--target-gain` | `3.00` | Objectif de gain net en USD avant arrêt automatique |
| `--max-trades` | *illimité* | Limite optionnelle de trades (utile pour les tests) |
| `--csv-name` | `trades.csv` | Nom du fichier CSV dans `logs/` |

### Runner démo par tranches (`bot/run_periods_demo.py`)
```bash
python bot/run_periods_demo.py --base-capital 4.00 --target-gain 1.00 --max-periods 1
```

---

## 4. Résultats de nos tests & honnêteté statistique

Sur plus de **60 000 ticks réels** (10 indices Volatility) et **50 000 simulations Monte-Carlo** (à 2 ticks, mise fixe `1,00 USD`, objectif `+4,00 USD` depuis `4,00 USD`) :

| Growth Rate (2 ticks) | Gain / Win | KO moyen (60k ticks) | EV / trade | Réussite MC (`4→8 USD`) |
| :---: | :---: | :---: | :---: | :---: |
| `1 %` | `+0,02 USD` | `2,88 %` | `-0,0094 USD` | `3,1 %` |
| `2 %` | `+0,04 USD` | `4,40 %` | `-0,0057 USD` | `23,7 %` |
| `3 %` | `+0,06 USD` | `6,40 %` | `-0,0078 USD` | `24,5 %` |
| `4 %` | `+0,08 USD` | `8,45 %` | `-0,0113 USD` | `23,2 %` |
| `5 %` | `+0,10 USD` | `10,51 %` | `-0,0156 USD` | `21,1 %` |

Ce dépôt constitue avant tout une **base technique propre** (client WebSocket asynchrone, gestion du risque, logging CSV) facilement adaptable à d'autres contrats ou marchés.

---

## Licence

MIT — Utilisation libre à vos propres risques.
