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
    """
    Salva o DataFrame no PostgreSQL (Supabase) utilizando a DATABASE_URL.
    """
    # 1. Tenta ler a URL dos Secrets do GitHub Actions. 
    # 2. Se não encontrar, você pode colocar sua URL local para testes.
    connection_string = os.getenv('DATABASE_URL')

    if not connection_string:
        raise ValueError("A variável DATABASE_URL não foi encontrada. Verifique os Secrets do GitHub.")

    # Ajuste necessário para garantir compatibilidade com SQLAlchemy 2.0+
    if connection_string.startswith("postgres://"):
        connection_string = connection_string.replace("postgres://", "postgresql+psycopg2://", 1)
    elif not connection_string.startswith("postgresql+psycopg2://"):
        connection_string = connection_string.replace("postgresql://", "postgresql+psycopg2://", 1)

    engine = create_engine(connection_string)

    # Salva os dados na tabela do Supabase
    df.to_sql('stg_precos_crypto', engine, if_exists='append', index=False)
    print(f"✅ {len(df)} registros enviados para a nuvem com sucesso!")

@flow(name="Ingestão de Preços Crypto")
def pipeline_crypto():
    """
    Flow principal de extração e carga.
    """
    dados_api = buscar_precos()
    salvar_no_dw(dados_api)

if __name__ == "__main__":
    pipeline_crypto()