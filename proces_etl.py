import pandas as pd
import sqlite3
import requests
import logging
from datetime import datetime
import os

# --- KONFIGURACJA LOGOWANIA ---
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s [%(levelname)s] %(message)s',
    handlers=[
        logging.FileHandler("etl_millennium.log", encoding='utf-8'),
        logging.StreamHandler()
    ]
)

def get_nbp_rate(currency_code):
    """Pobiera aktualny kurs waluty z API NBP"""
    if currency_code == 'PLN':
        return 1.0
    try:
        url = f"https://api.nbp.pl/api/exchangerates/rates/a/{currency_code}/?format=json"
        response = requests.get(url, timeout=10)
        response.raise_for_status()
        data = response.json()
        rate = data['rates'][0]['mid']
        logging.info(f"Pobrano kurs {currency_code}: {rate}")
        return rate
    except Exception as e:
        logging.warning(f"Błąd API dla {currency_code}. Używam kursu 1.0. Szczegóły: {e}")
        return 1.0

def run_etl_process():
    # ZMIENIONA NAZWA BAZY ZGODNIE Z TWOIM SCREENEM
    db_name = 'schemat_gwiazdy.db' 
    logging.info(f"Rozpoczęcie procesu ETL. Cel: {db_name}")

    # Sprawdzenie plików wejściowych
    if not os.path.exists('transakcje.csv') or not os.path.exists('klienci.json'):
        logging.error("BRAK PLIKÓW! Upewnij się, że transakcje.csv i klienci.json są w tym samym folderze.")
        return

    try:
        # 1. EXTRACT
        logging.info("Wczytywanie danych źródłowych...")
        df_trans = pd.read_csv('transakcje.csv')
        df_cust_raw = pd.read_json('klienci.json')

        # 2. TRANSFORM
        logging.info("Transformacja danych i pobieranie kursów walut...")
        
        # Pobieranie kursów z API NBP
        unique_currencies = df_trans['waluta'].unique()
        rates_map = {curr: get_nbp_rate(curr) for curr in unique_currencies}

        # Przeliczenie kwot
        df_trans['kwota_pln'] = df_trans.apply(
            lambda x: round(x['kwota'] * rates_map.get(x['waluta'], 1.0), 2), axis=1
        )

        # Przygotowanie dat
        df_trans['data'] = pd.to_datetime(df_trans['data'])
        df_trans['id_daty'] = df_trans['data'].dt.strftime('%Y%m%d').astype(int)

        # Wymiar czasu
        dim_date = pd.DataFrame({'pelna_data': df_trans['data'].unique()})
        dim_date['id_daty'] = dim_date['pelna_data'].dt.strftime('%Y%m%d').astype(int)
        dim_date['rok'] = dim_date['pelna_data'].dt.year
        dim_date['miesiac'] = dim_date['pelna_data'].dt.month
        dim_date['dzien_tygodnia'] = dim_date['pelna_data'].dt.day_name()
        dim_date['pelna_data'] = dim_date['pelna_data'].dt.strftime('%Y-%m-%d')

        # 3. LOAD
        conn = sqlite3.connect(db_name)
        
        # Incremental Load (sprawdzanie duplikatów klientów)
        try:
            existing_cust_ids = pd.read_sql("SELECT id_klienta FROM dim_customers", conn)['id_klienta'].tolist()
        except:
            existing_cust_ids = []

        df_cust_to_load = df_cust_raw.rename(columns={'id_klient': 'id_klienta', 'nazwisko': 'imie_nazwisko'})
        df_cust_to_load = df_cust_to_load[~df_cust_to_load['id_klienta'].isin(existing_cust_ids)]

        if not df_cust_to_load.empty:
            df_cust_to_load.to_sql('dim_customers', conn, if_exists='append', index=False)
            logging.info(f"Dodano {len(df_cust_to_load)} nowych klientów.")

        dim_date.to_sql('dim_date', conn, if_exists='replace', index=False)

        # Tabela Faktów
        fact_sales = df_trans[['id_klient', 'id_prod', 'id_daty', 'kwota_pln', 'waluta']].rename(columns={
            'id_klient': 'id_klienta',
            'id_prod': 'id_produktu',
            'waluta': 'waluta_oryginalna'
        })
        
        fact_sales.to_sql('fact_sales', conn, if_exists='append', index=False)
        
        logging.info("PROCES ETL ZAKOŃCZONY SUKCESEM!")
        conn.close()

    except Exception as e:
        logging.error(f"WYSTĄPIŁ BŁĄD: {e}")

if __name__ == "__main__":
    run_etl_process()