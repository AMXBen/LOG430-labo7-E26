ÉTS - LOG430 - Architecture logicielle - Été 2026

Étudiant : Benoit Amouroux - AMOB66320201

# Labo 07 — Rapport

## 1. Quelle est la différence entre la communication entre `store_manager` et `coolriel` dans ce labo et la communication entre `store_manager` et `payments_api` que nous avons implémentée pendant le labo 5 ? Expliquez avec des extraits de code ou des diagrammes et discutez des avantages et des inconvénients.

### Observation du flux (activité 1)

En créant des utilisateurs via `POST /users` sur le Store Manager (`localhost:5000`), on observe dans les logs de Coolriel la réception asynchrone des événements Kafka, puis la génération des courriels HTML :

```
UserEventConsumer - DEBUG - Evenement : UserCreated
Handler - DEBUG - Courriel HTML généré à Ada Act1 (ID: 5), output/welcome_5.html
UserEventConsumer - DEBUG - Evenement : UserCreated
Handler - DEBUG - Courriel HTML généré à Alan Act1 (ID: 6), output/welcome_6.html
```

Le Store Manager répond `201` immédiatement après l’écriture MySQL et la publication Kafka ; Coolriel traite l’événement indépendamment et écrit `welcome_{id}.html` dans `output/`.

### Labo 5 — communication synchrone (HTTP / request-response)

Lors de la création d’une commande, le Store Manager appelait `payments_api` **de manière synchrone** via KrakenD. Il bloquait jusqu’à recevoir le `payment_id` pour construire le lien de paiement :

```python
# write_order.py (labo 5) — request_payment_link
response_from_payment_service = requests.post(
    'http://api-gateway:8080/payments-api/payments',
    json=payment_transaction,
    headers={'Content-Type': 'application/json'}
)
response_from_payment_service.raise_for_status()
payment_id = response_from_payment_service.json()['payment_id']
return f"http://api-gateway:8080/payments-api/payments/process/{payment_id}"
```

KrakenD route ensuite vers le backend (`krakend.json`) :

```json
"endpoint": "/payments-api/payments",
"backend": [{ "url_pattern": "/payments", "host": ["http://payments_api:5009"] }]
```

Le flux est donc **couplé dans le temps** : `store_manager` → HTTP → `api-gateway` → HTTP → `payments_api` → réponse JSON → reprise du traitement de la commande.

### Labo 7 — communication asynchrone (Kafka / pub-sub)

Ici, après `commit` MySQL, le Store Manager **publie un événement** sur le topic `user-events` et n’attend aucune réponse de Coolriel :

```python
# write_user.py (store_manager)
user_event_producer = UserEventProducer()
user_event_producer.get_instance().send('user-events', value={
    'event': 'UserCreated',
    'id': new_user.id,
    'name': new_user.name,
    'email': new_user.email,
    'datetime': str(datetime.datetime.now())
})
```

Le producteur Kafka sérialise le dict en JSON :

```python
# user_event_producer.py
self.producer = KafkaProducer(
    bootstrap_servers=config.KAFKA_HOST,
    value_serializer=lambda dict: json.dumps(dict).encode('utf-8')
)
```

Coolriel consomme le topic en boucle, détermine le type d’événement, puis délègue au handler :

```python
# user_event_consumer.py — extrait
for message in self.consumer:
    self._process_message(message.value)
# ...
handler = self.registry.get_handler(event_type)
handler.handle(event_data)
```

`UserCreatedHandler` génère le HTML à partir du template et l’écrit sur disque — sans rappeler le Store Manager :

```python
# user_created_handler.py — extrait
filename = os.path.join(self.output_dir, f"welcome_{user_id}.html")
with open(filename, 'w', encoding='utf-8') as f:
    f.write(html_content)
```

### Diagramme comparatif

```mermaid
sequenceDiagram
    participant Client
    participant SM as store_manager
    participant GW as KrakenD
    participant Pay as payments_api
    participant K as Kafka
    participant CR as coolriel

    Note over Client,Pay: Labo 5 — synchrone (HTTP)
    Client->>SM: POST /orders
    SM->>GW: POST /payments-api/payments
    GW->>Pay: POST /payments
    Pay-->>GW: {payment_id}
    GW-->>SM: {payment_id}
    SM-->>Client: 201 {order_id}

    Note over Client,CR: Labo 7 — asynchrone (Kafka)
    Client->>SM: POST /users
    SM->>K: publish UserCreated
    SM-->>Client: 201 {user_id}
    K-->>CR: UserCreated
    CR->>CR: welcome_{id}.html
```

### Différence essentielle

| Critère | Labo 5 (`payments_api`) | Labo 7 (`coolriel`) |
|---------|-------------------------|---------------------|
| Style | Request / response HTTP | Pub / sub (événements) |
| Médiateur | KrakenD (API Gateway) | Apache Kafka (broker) |
| Attente | Oui — le Store Manager bloque | Non — fire-and-forget après publish |
| Couplage | Temporel + contractuel (URL, schema JSON de réponse) | Faible — seuls le topic et le format d’événement sont partagés |
| Connaissance mutuelle | SM doit connaître l’endpoint gateway | SM ne connaît pas Coolriel ; Coolriel ne connaît pas SM |

### Avantages et inconvénients

**HTTP synchrone (labo 5)**  
- Avantages : simple à comprendre ; résultat immédiat (`payment_id` disponible dans la même requête) ; erreurs HTTP directement visibles (`raise_for_status`). Adapté quand l’appelant **a besoin** du résultat pour continuer (lien de paiement).  
- Inconvénients : couplage fort — si `payments_api` ou KrakenD est down/lent, la création de commande échoue ou ralentit ; latence ajoutée au chemin critique ; difficile d’ajouter d’autres consommateurs sans multiplier les appels HTTP.

**Kafka / event-driven (labo 7)**  
- Avantages : découplage — Coolriel peut redémarrer sans bloquer les créations d’utilisateurs ; le broker tamponne les messages ; plusieurs consommateurs peuvent s’abonner au même topic ; le chemin critique du Store Manager reste court (MySQL + publish).  
- Inconvénients : pas de confirmation synchrone que le courriel a bien été généré ; cohérence éventuelle ; diagnostic plus distribué (logs SM + Kafka + Coolriel) ; infrastructure supplémentaire à opérer ; delivery at-least-once possible (idempotence à gérer côté consommateur en production).

**En résumé :** le labo 5 illustre une intégration **synchrone orientée commande** (j’appelle un service et j’attends sa réponse), alors que le labo 7 illustre une intégration **asynchrone orientée événement** (je signale qu’un fait s’est produit ; d’autres services réagissent indépendamment).

---

## 2. Quelles méthodes avez-vous modifiées dans `src/orders/commands/write_user.py`? Illustrez avec des captures d'écran ou des extraits de code.

Les deux méthodes du module ont été adaptées pour prendre en charge `user_type_id` (persistance MySQL **et** propagation dans les événements Kafka, utile pour l’activité 4).

### `add_user`

Signature étendue : `add_user(name, email, user_type_id=1)`. Validation du type, création du `User` avec la nouvelle colonne, puis inclusion de `user_type_id` dans l’événement `UserCreated` :

```python
def add_user(name: str, email: str, user_type_id: int = 1):
    if not name or not email:
        raise ValueError("Cannot create user. A user must have name and email.")
    if user_type_id is None:
        raise ValueError("Cannot create user. A user must have a user_type_id.")

    # ...
    new_user = User(name=name, email=email, user_type_id=user_type_id)
    session.add(new_user)
    session.flush()
    session.commit()

    user_event_producer.get_instance().send('user-events', value={
        'event': 'UserCreated',
        'id': new_user.id,
        'name': new_user.name,
        'email': new_user.email,
        'user_type_id': new_user.user_type_id,
        'datetime': str(datetime.datetime.now())
    })
```

Côté contrôleur, `create_user` lit `user_type_id` dans le JSON (défaut `1` = Client) et le passe à `add_user`.

### `delete_user`

Avant la suppression, on capture aussi `user_type_id` pour l’événement `UserDeleted` (le type doit être connu de Coolriel pour personnaliser le message d’au revoir) :

```python
deleted_event = {
    'event': 'UserDeleted',
    'id': user.id,
    'name': user.name,
    'email': user.email,
    'user_type_id': user.user_type_id,
    'datetime': str(datetime.datetime.now())
}
session.delete(user)
session.commit()
user_event_producer.get_instance().send('user-events', value=deleted_event)
```

### Schéma associé (`db-init/init.sql`)

Table `user_types` (Client=1, Employee=2, Manager=3) et colonne `users.user_type_id` avec `FOREIGN KEY` vers `user_types(id)`. Après `docker compose down -v` + `up -d`, les données seed confirment le schéma :

| id | name | user_type_id |
|----|------|--------------|
| 1 | Ada Lovelace | 1 (Client) |
| 4 | Jane Doe | 2 (Employee) |
| 5 | Da Boss | 3 (Manager) |

### Test API

Création d’un employé puis lecture :

```json
POST /users  { "name": "Emp Act3", "email": "...", "user_type_id": 2 }
→ { "user_id": 6 }

GET /users/6
→ { "id": 6, "name": "Emp Act3", "email": "...", "user_type_id": 2 }
```

Coolriel reçoit bien les `UserCreated` / `UserDeleted` correspondants (logs `welcome_6.html` / `goodbye_6.html`).

---

## 3. Comment avez-vous implémenté la vérification du type d'utilisateur ? Illustrez avec des captures d'écran ou des extraits de code.

Le `user_type_id` voyage déjà dans l’événement Kafka (activité 3). Dans Coolriel, chaque handler lit ce champ et sélectionne le texte du courriel via un dictionnaire de messages.

### Module `user_type_messages.py`

Constantes alignées sur `user_types` (1=Client, 2=Employee, 3=Manager) et fonction `resolve_message` (défaut = Client si type absent/invalide) :

```python
WELCOME_MESSAGES = {
    1: "Merci d'avoir visité notre magasin. ...",
    2: "Salut et bienvenue dans l'équipe !",
    3: "Bienvenue dans l'équipe de direction ! ...",
}

GOODBYE_MESSAGES = {
    1: "Nous supprimons votre compte à votre demande. Merci d'avoir été client ...",
    2: "Merci pour votre contribution à l'équipe. Bonne continuation !",
    3: "Merci pour votre leadership au Magasin du Coin. ...",
}

def resolve_message(messages: dict, user_type_id) -> str:
    type_id = int(user_type_id) if user_type_id is not None else 1
    return messages.get(type_id, messages[1])
```

### Handlers

Les templates HTML exposent un placeholder `{{message}}`. Exemple pour la création :

```python
user_type_id = event_data.get('user_type_id', 1)
message = resolve_message(WELCOME_MESSAGES, user_type_id)
# ...
html_content = html_content.replace("{{message}}", message)
```

Même logique dans `UserDeletedHandler` avec `GOODBYE_MESSAGES`.

### Résultat observé

| Type | Welcome (extrait) | Goodbye (extrait) |
|------|-------------------|-------------------|
| Client (1) | Merci d'avoir visité notre magasin... | Merci d'avoir été client... |
| Employee (2) | Salut et bienvenue dans l'équipe ! | Merci pour votre contribution à l'équipe... |
| Manager (3) | Bienvenue dans l'équipe de direction ! | Merci pour votre leadership... |

Logs Coolriel après création/suppression d’un employé et d’un client : événements `UserCreated` / `UserDeleted` avec `type: 2` ou `type: 1`, fichiers `welcome_*.html` / `goodbye_*.html` contenant le bon message.

---

## 4. Comment Kafka utilise-t-il son système de partitionnement pour atteindre des performances de lecture élevées ?

D’après la [documentation officielle Kafka (Topics and Logs / Consumers)](https://kafka.apache.org/24/documentation.html#intro_topics), le partitionnement est l’unité de parallélisme qui permet à Kafka d’offrir une lecture à haut débit.

### Points principaux

1. **Topic = journal partitionné**  
   Un topic est découpé en *partitions*. Chaque partition est une séquence ordonnée et immuable d’enregistrements (commit log), chaque message ayant un *offset* unique dans sa partition.

2. **Passage à l’échelle du stockage**  
   Une partition doit tenir sur les serveurs qui l’hébergent, mais un topic peut avoir **beaucoup de partitions**. Le volume total n’est donc plus limité à un seul disque/serveur.

3. **Parallélisme de consommation**  
   Au sein d’un *consumer group*, Kafka **répartit les partitions** entre les instances de consommateurs : chaque partition n’est lue que par **un** consommateur du groupe à un instant donné. Plusieurs consommateurs lisent donc en parallèle des parties disjointes du topic → throughput de lecture proportionnel au nombre de partitions (et de consommateurs, jusqu’à ce plafond).

4. **Ordre local, charge globale**  
   L’ordre total n’est garanti **qu’à l’intérieur d’une partition**. En partitionnant (ex. par clé), on combine un ordre utile pour une entité et un équilibrage de charge sur le cluster.

5. **Consommateurs « bon marché »**  
   Kafka ne stocke par consommateur que l’offset. Les messages restent disponibles selon la politique de rétention (indépendamment du fait d’avoir été lus), ce qui permet de relire l’historique sans pénaliser les autres lecteurs — base de l’*event sourcing*.

6. **Distribution et réplication**  
   Les partitions sont réparties (et éventuellement répliquées) sur les brokers ; un *leader* gère les lectures/écritures de chaque partition, ce qui équilibre aussi la charge côté cluster.

### Lien avec notre labo

Nous avons configuré Kafka pour **retenir** les messages (prérequis à l’event sourcing / activité 6) :

```yml
KAFKA_LOG_RETENTION_HOURS: 168      # 7 jours
KAFKA_LOG_RETENTION_BYTES: 1073741824  # 1 Go
KAFKA_LOG_SEGMENT_BYTES: 214748364     # segments ~200 Mo
```

Après `docker compose up -d --force-recreate kafka`, ces variables sont actives dans le conteneur. Des créations/suppressions d’utilisateurs (activité 5) ont ensuite été publiées sur `user-events` pour alimenter le journal qui sera relu par le consommateur historique.

**En résumé :** Kafka atteint de hautes performances de lecture en découpant chaque topic en partitions indépendantes, lues en parallèle par les membres d’un consumer group, tout en gardant un commit log séquentiel efficace par partition.

---

## 5. Combien d'événements avez-vous récupérés dans votre historique ? Illustrez avec le fichier JSON généré.

**24 événements** ont été récupérés depuis le topic `user-events` (offsets 0 à 23) et écrits dans `output/user_events_history.json`.

### Implémentation (activités 6–7)

`UserEventHistoryConsumer` utilise un `group_id` distinct (`coolriel-group-history`), `auto_offset_reset=earliest` et `consumer_timeout_ms=5000`. Les événements sont accumulés en mémoire puis sérialisés **une seule fois** avec `json.dumps` en fin de boucle.

Dans `coolriel.py`, le consommateur historique est démarré **avant** le `UserEventConsumer` live :

```
Coolriel - INFO - Lecture de l'historique des événements (earliest)...
UserEventHistoryConsumer - INFO - Démarrer un consommateur : coolriel-group-history
...
UserEventHistoryConsumer - INFO - Historique terminé : 24 événement(s) enregistré(s) dans output/user_events_history.json
UserEventHistoryConsumer - INFO - Arrêter le consommateur!
UserEventConsumer - INFO - Démarrer un consommateur : coolriel-group
```

### Extrait de `output/user_events_history.json`

```json
[
  {
    "event": "UserCreated",
    "id": 4,
    "name": "Setup Test",
    "email": "setup-test-454449835@example.com",
    "datetime": "2026-07-14 13:57:23.772351"
  },
  {
    "event": "UserCreated",
    "id": 5,
    "name": "Ada Act1",
    "email": "ada.act1-1763551629@example.com",
    "datetime": "2026-07-14 14:06:27.560399"
  },
  {
    "event": "UserDeleted",
    "id": 8,
    "name": "Bye Act2b",
    "email": "bye.act2b-409605014@example.com",
    "datetime": "2026-07-14 14:13:33.241475"
  },
  {
    "event": "UserCreated",
    "id": 6,
    "name": "Emp Act3",
    "email": "emp.act3-719245713@magasinducoin.ca",
    "user_type_id": 2,
    "datetime": "2026-07-14 14:16:09.837320"
  }
  // ... 20 autres événements (création/suppression Act4, Act5, Hist1/2, etc.)
]
```

Le fichier complet fait ~4,4 Ko et reconstitue la séquence des opérations utilisateur effectuées pendant le labo local (event sourcing sur Kafka).

---

## 6. Observations du test de charge (Locust)

### Paramètres (même consigne que labo 4, activité 5)

| Paramètre | Valeur |
|-----------|--------|
| Locustfile | `locustfiles/locustfile_users_load.py` |
| Cibles | `POST /users`, `POST /users` + `DELETE /users/:id` |
| Utilisateurs | 150 |
| Spawn rate | 2 / s |
| Durée | 120 s |
| Host | `http://store_manager:5000` (**local** — VM LXD hors ligne) |

Chaque création/suppression publie aussi un événement Kafka (`UserCreated` / `UserDeleted`) consommé par Coolriel.

### Résultats (Statistics)

| Endpoint | # reqs | # fails | Échec % | Avg (ms) | Médiane (ms) | Max (ms) | req/s |
|----------|--------|---------|---------|----------|--------------|----------|-------|
| POST /users | 3555 | 23 | 0,64 % | 66 | 36 | 563 | ~30 |
| POST /users (cycle) | 2378 | 13 | 0,54 % | 66 | 36 | 567 | ~20 |
| DELETE /users/:id | 2362 | 11 | 0,46 % | 57 | 32 | 415 | ~20 |
| **Total** | **8295** | **47** | **0,56 %** | **64** | **35** | **567** | **~70** |

Rapport HTML : `rapport/results_labo7_users.html` (et CSV associés).

### Observations

1. **Capacité globale** : avec 150 utilisateurs simultanés en local, le Store Manager tient le coup sur ~70 req/s avec un taux d’échec faible (~0,6 %). Les latences restent correctes (médiane ~35 ms, P95 ~210 ms).

2. **Point de saturation** : les 47 erreurs apparaissent en **rafale** autour de la montée en charge (premier pic vers ~14:25:25), puis le compteur d’échecs se stabilise — Locust continue ensuite à ~100 req/s avec `Failures/s ≈ 0`. Ce n’est donc pas un effondrement permanent comme au labo 4 sur les rapports lourds, mais un **stress ponctuel**.

3. **Cause des échecs** : exclusivement MySQL — `1040 Too many connections` (DatabaseError / OperationalError). Les messages dans l’onglet Failures pointent vers le pool SQLAlchemy / MySQL, pas vers Kafka ni Coolriel (qui restent asynchrones et hors du chemin HTTP critique).

4. **Impact Kafka / event-driven** : le surcoût de `KafkaProducer.send` après le commit MySQL reste acceptable (temps moyens ~60–66 ms pour POST). Le goulot d’étranglement sous charge reste **MySQL** (limite de connexions), cohérent avec les labos précédents.

5. **Note environnement** : test exécuté en local faute d’accès à la VM (`fiware-1`). En production VM, les chiffres absolus (seuil d’échec, RPS) pourraient différer selon CPU/RAM et `max_connections` MySQL.

---
