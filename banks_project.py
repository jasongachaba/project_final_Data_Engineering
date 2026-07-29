import os
from datetime import datetime
import pandas as pd
import sqlite3
import requests
from bs4 import BeautifulSoup

# Variables globales du projet
url = 'https://web.archive.org/web/20230908091635/https://en.wikipedia.org/wiki/List_of_largest_banks'
exchange_csv_url = "https://cf-courses-data.s3.us.cloud-object-storage.appdomain.cloud/IBMSkillsNetwork-PY0221EN-Coursera/labs/v2/exchange_rate.csv"

table_attribs_extract = ["Name", "MC_USD_Billion"]
table_attribs_final = ["Name", "MC_USD_Billion", "MC_GBP_Billion", "MC_EUR_Billion", "MC_INR_Billion"]

log_file = "code_log.txt"
target_file = "Largest_banks_data.csv"
currency_csv = "exchange_rate.csv"
db_name = "Banks.db"
table_name = "Largest_banks"

# Téléchargement automatique de exchange_rate.csv s'il n'existe pas
if not os.path.exists(currency_csv):
    print(f"Téléchargement du fichier de taux de change '{currency_csv}'...")
    response = requests.get(exchange_csv_url)
    with open(currency_csv, 'wb') as f:
        f.write(response.content)
    print("Téléchargement terminé.")
else:
    print(f"Le fichier '{currency_csv}' existe déjà.")


def log_progress(message):
    ''' Enregistre les messages horodatés dans le fichier log '''
    timestamp_format = '%Y-%b-%d-%H:%M:%S'
    now = datetime.now()
    timestamp = now.strftime(timestamp_format) 
    with open(log_file, "a", encoding="utf-8") as f: 
        f.write(timestamp + ' : ' + message + '\n')


# ==========================================
# TÂCHE 2 : EXTRACTION
# ==========================================
def extract(url, table_attribs):
    ''' Extrait le Top 10 des banques (Données brutes en USD uniquement) '''
    page = requests.get(url).text
    data = BeautifulSoup(page, 'html.parser')
    
    tables = data.find_all('tbody')
    first_table = tables[0]
    rows = first_table.find_all('tr')
    
    data_list = []

    for row in rows:
        col = row.find_all('td')
        if len(col) >= 3:
            # On cherche tous les liens <a> dans la colonne du nom
            anchors = col[1].find_all('a')
            
            # Si un lien existe, on prend le dernier (évite le lien du drapeau)
            if len(anchors) > 0:
                bank_name = anchors[-1].text.strip()
            else:
                bank_name = col[1].text.strip()
            
            raw_mc = col[2].text.strip().replace('\n', '').replace(',', '')
            market_cap = float(raw_mc)

            data_list.append({
                "Name": bank_name,
                "MC_USD_Billion": market_cap
            })

    df = pd.DataFrame(data_list, columns=table_attribs)
    print(df)
    return df.head(10)
# ==========================================
# TÂCHE 3 : TRANSFORMATION
# ==========================================
def transform(df, csv_path):
    ''' Ajoute les colonnes calculées en EUR, GBP et INR arrondies à 2 décimales '''
    exchange_df = pd.read_csv(csv_path)
    exchange_rate = exchange_df.set_index('Currency')['Rate'].to_dict()

    df['MC_GBP_Billion'] = (df['MC_USD_Billion'] * exchange_rate['GBP']).round(2)
    df['MC_EUR_Billion'] = (df['MC_USD_Billion'] * exchange_rate['EUR']).round(2)
    df['MC_INR_Billion'] = (df['MC_USD_Billion'] * exchange_rate['INR']).round(2)

    return df


# ==========================================
# TÂCHE 4 : CHARGEMENT CSV
# ==========================================
def load_to_csv(df, output_path):
    ''' Enregistre le DataFrame dans un fichier CSV '''
    df.to_csv(output_path, index=False)


# ==========================================
# TÂCHE 5 : CHARGEMENT BASE DE DONNÉES SQL
# ==========================================
def load_to_db(df, sql_connection, table_name):
    ''' Enregistre le DataFrame dans la table SQLite '''
    df.to_sql(table_name, sql_connection, if_exists='replace', index=False)


# ==========================================
# TÂCHE 6 : REQUÊTES DE VÉRIFICATION
# ==========================================
def run_queries(query_statement, sql_connection):
    ''' Exécute et affiche le résultat d'une requête SQL '''
    print(f"\n[REQUÊTE SQL] : {query_statement}")
    query_output = pd.read_sql(query_statement, sql_connection)
    print(query_output)


# ==========================================
# SÉQUENCE D'EXÉCUTION DU PIPELINE ETL
# ==========================================
log_progress('Preliminaries complete. Initiating ETL process')

# 1. Extraction
log_progress('Data extraction started')
df_extracted = extract(url, table_attribs_extract)
log_progress('Data extraction complete')

# 2. Transformation
log_progress('Data transformation started')
df_transformed = transform(df_extracted, currency_csv)
log_progress('Data transformation complete')

# 3. Sauvegarde CSV
log_progress('Data saving to CSV started')
load_to_csv(df_transformed, target_file)
log_progress('Data saved to CSV file')
print("✅ Données sauvegardées dans le CSV avec succès.")

# 4. Sauvegarde dans SQLite3
log_progress('SQL Database connection initiated')
conn = sqlite3.connect(db_name)

log_progress('Data loading to DB started')
load_to_db(df_transformed, conn, table_name)
log_progress('Data loaded to Database as table')
print("✅ Données insérées dans SQLite3 avec succès.")

# 5. Exécution de requêtes de contrôle
log_progress('Running queries')
run_queries(f"SELECT * FROM {table_name}", conn)
run_queries(f"SELECT AVG(MC_GBP_Billion) FROM {table_name}", conn)
run_queries(f"SELECT * FROM {table_name} LIMIT 5", conn)

# Fermeture de la connexion
conn.close()
log_progress('Server connection closed')
log_progress('Process Finished')