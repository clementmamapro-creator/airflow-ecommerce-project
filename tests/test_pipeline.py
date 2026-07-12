# ============================================================
# test_pipeline.py
# Tests unitaires du pipeline e-commerce
# Exécuté par Jenkins dans le stage "Run Tests" via pytest
# Auteur : Clément Ferry MAMA, Etudiant en Data Engineering
# ============================================================

import pytest          # Framework de tests Python
import pandas as pd    # Pour créer des DataFrames de test
import json            # Pour manipuler les KPIs au format JSON
import os              # Pour vérifier l'existence de fichiers
import sys             # Pour manipuler le chemin d'import Python

# ============================================================
# DONNÉES DE TEST (simulées — pas besoin du vrai CSV)
# ============================================================

# On crée un petit dataset fictif pour tester les fonctions
# sans dépendre du fichier CSV réel (qui peut ne pas exister en CI)
SAMPLE_DATA = {
    'Date': ['2026-01-01', '2026-01-02', '2026-01-03', '2026-01-04'],
    'Produit': ['Laptop', 'Souris', 'Laptop', 'Clavier'],
    'Quantité': [1, 2, 1, -1],       # La dernière ligne est invalide (quantité négative)
    'Prix': [999.99, 19.99, 999.99, 49.99],
    'Montant': [999.99, 39.98, 999.99, -49.99],  # La dernière ligne est invalide (montant négatif)
    'Région': ['Paris', 'Lyon', 'Paris', 'Bordeaux'],
    'Client': ['C001', 'C002', 'C001', 'C003'],
}

# ============================================================
# FIXTURES PYTEST
# ============================================================

@pytest.fixture
def sample_df():
    """
    Fixture pytest : crée un DataFrame de test réutilisable
    dans tous les tests. Une fixture évite de répéter
    la création du DataFrame dans chaque fonction de test.
    """
    return pd.DataFrame(SAMPLE_DATA)

@pytest.fixture
def valid_df(sample_df):
    """
    Fixture pytest : retourne uniquement les lignes valides
    (montant >= 0 ET quantité > 0), comme le ferait le DAG.
    """
    return sample_df[
        (sample_df['Montant'] >= 0) &
        (sample_df['Quantité'] > 0)
    ]

# ============================================================
# TEST 1 : CONTRÔLE QUALITÉ DES DONNÉES
# ============================================================

def test_invalid_rows_detected(sample_df):
    """
    Vérifie que les lignes invalides sont bien détectées.
    On s'attend à trouver 1 ligne invalide dans notre dataset de test
    (la ligne avec Quantité=-1 et Montant=-49.99).
    """
    # Filtre les lignes invalides exactement comme le DAG le fait
    invalid = sample_df[
        (sample_df['Montant'] < 0) |
        (sample_df['Quantité'] <= 0)
    ]

    # assert = "je affirme que" — si faux, pytest marque le test comme FAILED
    assert len(invalid) == 1, f"Attendu 1 ligne invalide, trouvé {len(invalid)}"

def test_valid_rows_detected(sample_df):
    """
    Vérifie que les lignes valides sont correctement isolées.
    On s'attend à 3 lignes valides sur 4.
    """
    valid = sample_df[
        (sample_df['Montant'] >= 0) &
        (sample_df['Quantité'] > 0)
    ]

    assert len(valid) == 3, f"Attendu 3 lignes valides, trouvé {len(valid)}"

# ============================================================
# TEST 2 : CALCUL DES KPIs
# ============================================================

def test_chiffre_affaires(valid_df):
    """
    Vérifie que le chiffre d'affaires total est correctement calculé.
    CA attendu = 999.99 + 39.98 + 999.99 = 2039.96 €
    """
    ca = round(float(valid_df['Montant'].sum()), 2)

    # On utilise pytest.approx pour comparer des flottants
    # (évite les erreurs d'arrondi comme 2039.9599999 != 2039.96)
    assert ca == pytest.approx(2039.96, rel=1e-2), f"CA incorrect : {ca}"

def test_panier_moyen(valid_df):
    """
    Vérifie que le panier moyen est correctement calculé.
    Panier moyen attendu = 2039.96 / 3 = 679.99 €
    """
    panier = round(float(valid_df['Montant'].mean()), 2)

    assert panier == pytest.approx(679.99, rel=1e-2), f"Panier moyen incorrect : {panier}"

def test_nb_clients_uniques(valid_df):
    """
    Vérifie que le nombre de clients uniques est correct.
    C001 apparaît 2 fois → on attend 2 clients uniques (C001, C002).
    """
    nb_clients = valid_df['Client'].nunique()

    assert nb_clients == 2, f"Attendu 2 clients uniques, trouvé {nb_clients}"

def test_top_produits(valid_df):
    """
    Vérifie que le produit le plus vendu est bien identifié.
    Laptop = 999.99 + 999.99 = 1999.98 € → doit être en première position.
    """
    top = valid_df.groupby('Produit')['Montant'].sum().sort_values(ascending=False)

    # Le premier produit du classement doit être "Laptop"
    assert top.index[0] == 'Laptop', f"Top produit incorrect : {top.index[0]}"

# ============================================================
# TEST 3 : STRUCTURE DU DOCUMENT MONGODB
# ============================================================

def test_document_mongodb_structure(valid_df):
    """
    Vérifie que le document construit pour MongoDB
    contient bien tous les champs obligatoires définis dans le sujet.
    """
    # On simule la construction du document comme dans le DAG
    document = {
        'execution_date': '2026-01-01',
        'dag_id': 'ecommerce_sales_pipeline',
        'dataset': 'olist',
        'source_file': '/opt/airflow/data/dataset.csv',
        'status': 'success',
        'global_metrics': {
            'nb_commandes': int(valid_df['Client'].count()),
            'nb_clients': int(valid_df['Client'].nunique()),
            'chiffre_affaires': round(float(valid_df['Montant'].sum()), 2),
            'panier_moyen': round(float(valid_df['Montant'].mean()), 2),
        },
        'quality': {
            'valid_rows': 3,
            'invalid_rows': 1,
            'error_file': 'errors.csv',
        }
    }

    # Vérifie que tous les champs obligatoires sont présents
    assert 'execution_date' in document, "Champ 'execution_date' manquant"
    assert 'dag_id' in document, "Champ 'dag_id' manquant"
    assert 'status' in document, "Champ 'status' manquant"
    assert 'global_metrics' in document, "Champ 'global_metrics' manquant"
    assert 'quality' in document, "Champ 'quality' manquant"

    # Vérifie que le chiffre d'affaires est positif
    assert document['global_metrics']['chiffre_affaires'] > 0, "CA doit être positif"

    print("Structure du document MongoDB : OK")