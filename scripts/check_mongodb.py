# ============================================================
# check_mongodb.py
# Script de vérification des données stockées dans MongoDB
# Appelé par Jenkins dans le stage "Verify MongoDB"
# Auteur : Clément Ferry MAMA, Etudiant en Data Engineering
# ============================================================

import pymongo  # Bibliothèque Python pour communiquer avec MongoDB
import sys      # Permet de quitter le script avec un code d'erreur (sys.exit)
from datetime import datetime  # Pour afficher la date de vérification

# ============================================================
# CONFIGURATION DE LA CONNEXION
# ============================================================

# URI de connexion MongoDB — pointe vers le conteneur Docker "mongodb"
MONGO_URI = 'mongodb://mongodb:27017'

# Nom de la base de données créée par le DAG Airflow
DB_NAME = 'ecommerce_analytics'

# Nom de la collection qui stocke les métriques
COLLECTION_NAME = 'sales_metrics'

# ============================================================
# FONCTION PRINCIPALE DE VÉRIFICATION
# ============================================================

def verify_mongodb():
    """
    Vérifie que MongoDB contient bien des documents
    insérés par le DAG Airflow lors de la dernière exécution.
    Retourne 0 si OK, 1 si erreur (convention Unix pour Jenkins).
    """

    print(f"[{datetime.now()}] Connexion à MongoDB : {MONGO_URI}")

    try:
        # Connexion au serveur MongoDB avec un timeout de 5 secondes
        # serverSelectionTimeoutMS évite d'attendre indéfiniment si MongoDB est down
        client = pymongo.MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000)

        # Sélection de la base de données
        db = client[DB_NAME]

        # Sélection de la collection
        collection = db[COLLECTION_NAME]

        # Compte le nombre total de documents dans la collection
        total = collection.count_documents({})
        print(f"Documents trouvés dans '{COLLECTION_NAME}' : {total}")

        # Si aucun document n'existe, le pipeline n'a pas stocké de données → erreur
        if total == 0:
            print("ERREUR : Aucun document trouvé. Le DAG n'a peut-être pas tourné.")
            sys.exit(1)  # Code 1 = échec → Jenkins marquera le stage comme failed

        # Récupère le dernier document inséré (trié par date décroissante)
        last_doc = collection.find_one(sort=[('execution_date', pymongo.DESCENDING)])

        # Affiche les informations clés du dernier document
        print(f"Dernière exécution    : {last_doc.get('execution_date', 'N/A')}")
        print(f"Statut                : {last_doc.get('status', 'N/A')}")
        print(f"Chiffre d'affaires    : {last_doc.get('global_metrics', {}).get('chiffre_affaires', 'N/A')} €")
        print(f"Nombre de commandes   : {last_doc.get('global_metrics', {}).get('nb_commandes', 'N/A')}")
        print(f"Lignes valides        : {last_doc.get('quality', {}).get('valid_rows', 'N/A')}")
        print(f"Lignes invalides      : {last_doc.get('quality', {}).get('invalid_rows', 'N/A')}")

        # Fermeture propre de la connexion MongoDB
        client.close()

        print(f"[{datetime.now()}] Vérification MongoDB terminée avec succès.")
        sys.exit(0)  # Code 0 = succès → Jenkins marquera le stage comme passed

    except pymongo.errors.ServerSelectionTimeoutError:
        # Cette erreur survient si MongoDB est inaccessible (conteneur éteint, mauvais URI)
        print("ERREUR : Impossible de se connecter à MongoDB. Vérifiez que le conteneur est démarré.")
        sys.exit(1)  # Échec → Jenkins bloque le pipeline

# ============================================================
# POINT D'ENTRÉE DU SCRIPT
# ============================================================

# Ce bloc s'exécute uniquement si on lance le fichier directement
# (pas si on l'importe depuis un autre module Python)
if __name__ == '__main__':
    verify_mongodb()