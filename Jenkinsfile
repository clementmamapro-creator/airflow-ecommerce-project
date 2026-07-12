pipeline {
    agent any

    environment {
        AIRFLOW_HOME = '/opt/airflow'
        MONGO_URI = 'mongodb://mongodb:27017'
        DAG_ID = 'ecommerce_sales_pipeline'
    }

    stages {

        stage('Checkout') {
            steps {
                echo 'Récupération du code source depuis Git...'
                checkout scm
            }
        }

        stage('Install Dependencies') {
            steps {
                echo 'Installation des dépendances Python...'
                sh '''
                    pip install -r requirements.txt
                '''
            }
        }

        stage('Run Tests') {
            steps {
                echo 'Exécution des tests unitaires avec pytest...'
                sh '''
                    pytest tests/test_pipeline.py -v
                '''
            }
        }

        stage('Validate DAG') {
            steps {
                echo 'Validation syntaxique du DAG Airflow...'
                sh '''
                    python -m py_compile dags/ecommerce_sales_pipeline.py
                    echo "DAG valide."
                '''
            }
        }

        stage('Deploy DAG') {
            steps {
                echo 'Déploiement du DAG vers Airflow...'
                sh '''
                    cp dags/ecommerce_sales_pipeline.py ${AIRFLOW_HOME}/dags/
                    echo "DAG déployé avec succès."
                '''
            }
        }

        stage('Trigger DAG') {
            steps {
                echo 'Déclenchement du DAG Airflow...'
                sh '''
                    airflow dags trigger ${DAG_ID}
                    echo "DAG déclenché : ${DAG_ID}"
                '''
            }
        }

        stage('Verify MongoDB') {
            steps {
                echo 'Vérification des données stockées dans MongoDB...'
                sh '''
                    python scripts/check_mongodb.py
                '''
            }
        }
    }

    post {
        success {
            echo 'Pipeline exécuté avec succès.'
        }
        failure {
            echo 'Échec du pipeline. Vérifiez les logs ci-dessus.'
        }
    }
}