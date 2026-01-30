import os
import requests
import pandas as pd
from datetime import datetime
from sqlalchemy import create_engine
from dotenv import load_dotenv
from prefect import task, flow

# 1. Carrega as variáveis de ambiente do arquivo .env
load_dotenv()

@task(retries=3, retry_delay_seconds=10)
def buscar_precos():
    """
    Busca preços de criptomoedas via API pública.
    """
    url = "https://api.coingecko.com/api/v3/simple/price?ids=bitcoin,ethereum,solana&vs_currencies=usd"
    response = requests.get(url)
    response.raise_for_status() # Garante que erros de API parem a execução
    
    dados = response.json()
    
    # Transforma o JSON em um DataFrame organizado
    df = pd.DataFrame(dados).T.reset_index()
    df.columns = ['moeda', 'preco_usd']
    df['data_extracao'] = datetime.now()
    
    return df

@task
def salvar_no_dw(df):
    """
    Salva o DataFrame no PostgreSQL (Data Warehouse).
    """
    user = os.getenv('PG_USER')
    pwd = os.getenv('PG_PASSWORD')
    host = os.getenv('PG_HOST')
    port = os.getenv('PG_PORT')
    db = os.getenv('PG_DB')

    # String de conexão utilizando SQLAlchemy
    connection_string = f"postgresql+psycopg2://{user}:{pwd}@{host}:{port}/{db}"
    engine = create_engine(connection_string)

    # Salva os dados na tabela de staging
    df.to_sql('stg_precos_crypto', engine, if_exists='append', index=False)
    print(f"✅ {len(df)} registros salvos com sucesso no banco {db}!")

@flow(name="Ingestão de Preços Crypto")
def pipeline_crypto():
    """
    Flow principal de extração e carga.
    """
    dados_api = buscar_precos()
    salvar_no_dw(dados_api)

if __name__ == "__main__":
    pipeline_crypto()