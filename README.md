# Data Stack Template: Cripto ETL Pipeline 🚀

Este projeto implementa uma arquitetura de dados **Cloud-Native** e **Serverless** para extração, transformação e carga (ETL) de dados de mercado financeiro (Criptomoedas) em tempo real.

## 🏗️ Arquitetura do Projeto
A infraestrutura foi desenhada para operar de forma totalmente independente de hardware local, utilizando os seguintes componentes:

* **Ingestão de Dados:** Python (Requests & Pandas) extraindo dados da API CoinGecko.
* **Orquestração:** Prefect Cloud para monitoramento de fluxos e tarefas (`@flow` e `@task`).
* **Automação (CI/CD):** GitHub Actions como motor de execução agendada (Cron).
* **Banco de Dados (DW):** PostgreSQL hospedado no Supabase (Cloud).
* **Visualização:** Integrável com Power BI via conexão direta com o Supabase.

---

## 🛠️ Tecnologias Utilizadas
* **Python 3.10+**: Core da lógica de ETL.
* **SQLAlchemy & Psycopg2**: Interface de conexão com o banco de dados.
* **Prefect**: Orquestração e observabilidade de dados.
* **Supabase**: Banco de dados relacional gerenciado.
* **GitHub Actions**: Automação de pipelines.

---

## 🚀 Como Funciona
1.  **Agendamento:** O GitHub Actions dispara o pipeline automaticamente a cada hora cheia.
2.  **Ambiente Temporário:** Uma máquina virtual temporária (Ubuntu) é criada pelo GitHub.
3.  **Execução:** O Python instala as dependências do `requirements.txt` e executa o flow.
4.  **Armazenamento:** Os dados são persistidos na tabela `stg_precos_crypto` no Supabase.

---

## 📂 Estrutura de Pastas
```text
├── .github/workflows/    # Configurações do robô de automação (YAML)
├── flows/                # Scripts Python de ETL
├── .gitignore            # Arquivos ignorados pelo Git (logs e pastas locais)
├── requirements.txt      # Bibliotecas necessárias para a nuvem
└── README.md             # Documentação do projeto
