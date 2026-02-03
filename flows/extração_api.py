import os
import requests
import pandas as pd
from datetime import datetime
from sqlalchemy import create_engine
from prefect import task, flow

@task(retries=3, retry_delay_seconds=10)
def buscar_precos():
    """
    Busca preços de criptomoedas via API pública da CoinGecko.
    """
    url = "https://api.coingecko.com/api/v3/simple/price?ids=bitcoin,ethereum,solana&vs_currencies=usd"
    response = requests.get(url)
    response.raise_for_status() 
    
    dados = response.json()
    
    # Organiza os dados em um DataFrame
    df = pd.DataFrame(dados).T.reset_index()
    df.columns = ['moeda', 'preco_usd']
    df['data_extracao'] = datetime.now()
    
    return df

@task
def salvar_no_dw(df):
    # Puxa a URL do Secret do GitHub
    connection_string = os.getenv('DATABASE_URL')

    if not connection_string:
        raise ValueError("DATABASE_URL não configurada.")

    # Ajuste para garantir IPv4 e compatibilidade com SQLAlchemy
    # Adicionamos o driver 'postgresql+psycopg2' se não existir
    if connection_string.startswith("postgres://"):
        connection_string = connection_string.replace("postgres://", "postgresql+psycopg2://", 1)
    
    # DICA: No Supabase, se o erro de rede persistir, 
    # use a porta 6543 (Pooler) em vez de 5432
    if ":5432/" in connection_string:
        connection_string = connection_string.replace(":5432/", ":6543/")

    engine = create_engine(connection_string, connect_args={"connect_timeout": 10})

    df.to_sql('stg_precos_crypto', engine, if_exists='append', index=False)
    print(f"✅ Sucesso!")

@flow(name="Ingestão de Preços Crypto")
def pipeline_crypto():
    """
    Flow principal de extração e carga.
    """
    dados_api = buscar_precos()
    salvar_no_dw(dados_api)

if __name__ == "__main__":
    pipeline_crypto()