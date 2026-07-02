# Data Platform Core

Este repositório contém a infraestrutura básica unificada de DataOps desenvolvida pela LAMFO UNB. Trata-se de um modelo genérico e reutilizável para servir de base no desenvolvimento de pipelines de ingestão, orquestração e visualização de dados.

A documentação detalhada sobre a arquitetura da plataforma, as ferramentas utilizadas, a governança de dados em camadas (Medalhão), o funcionamento em produção, a divisão de CI/CD e a execução de RPAs está disponível em:
**[docs/architecture.md](file:///home/victor-schmidt/Documents/lamfo/data-platform-core/docs/architecture.md)**

---

## 1. Visão Geral da Stack

*   **Apache Airflow 3.2.2**: Responsável pela orquestração, agendamento de tarefas e controle de dependências entre execuções de ETL.
*   **Apache Superset**: Camada de Business Intelligence (BI) e visualização, utilizada para construir gráficos, dashboards interativos e exploração via consultas SQL.
*   **JupyterLab**: Ambiente interativo para prototipagem de algoritmos, análise exploratória rápida e desenvolvimento de modelos analíticos.
*   **PostgreSQL 18**: Banco de dados relacional que atua como repositório central de dados estruturados para as camadas analíticas.

---

## 2. Inicialização Local

### Pré-requisitos
*   Docker e Docker Compose instalados na máquina local.
*   Poetry (gerenciador de pacotes Python) instalado localmente.

### Passos para Execução

1.  **Configurar variáveis de ambiente**:
    Crie o arquivo `.env` local copiando as configurações de exemplo:
    ```bash
    cp .env.example .env
    ```

2.  **Subir os containers**:
    ```bash
    docker compose up -d --build
    ```

3.  **Configurar o Airflow** (variáveis, conexões e despausa das DAGs):
    ```bash
    make dev
    ```
    > Este passo configura a conexão com o banco, as variáveis de ambiente do Airflow e é necessário sempre que os containers forem recriados do zero.

4.  **Popular o banco de dados** (Bronze → Silver → Gold):

    Acesse o Airflow em http://localhost:8080 e dispare manualmente as DAGs de ingestão:
    - `antaq_port_vessels_daily_sync` — busca dados de atracações da ANTAQ (ONTL)
    - `conab_storage_monthly_sync` — busca dados de capacidade de armazenagem da CONAB (ONTL)

    Após as ingestões concluírem, a DAG `dbt_silver_gold_run` será disparada automaticamente pelo Airflow via sensor, gerando as camadas Silver (views padronizadas) e Gold (tabela consolidada `port_storage_capacity_vs_vessels`).

    > **Opcional**: Para rodar o DBT manualmente sem aguardar o scheduler:
    > ```bash
    > docker compose exec -e DBT_ALLOW_EXPERIMENTAL_ADAPTERS=true airflow dbt run \
    >   --project-dir /opt/airflow/dags/dbt/core \
    >   --profiles-dir /opt/airflow/dags/dbt/core
    > ```

5.  **Acessar o dashboard**:
    Acesse o Superset em http://localhost:8088 (usuário: `admin`, senha: `admin`) e abra o dashboard **"Logística de Grãos e Portos - CONAB vs ANTAQ"** para visualizar os dados da Gold.


---

## 3. Serviços e Credenciais de Acesso

Após a inicialização completa, os serviços estarão disponíveis nos seguintes endereços:

| Serviço | Porta Local | URL de Acesso | Usuário Padrão | Senha Padrão | Observação |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **Apache Airflow** | `8080` | http://localhost:8080 | `admin` <br> `airflow` | `admin` <br> `airflow` | Autenticação estática definida via `simple_auth_passwords.json` |
| **Apache Superset** | `8088` | http://localhost:8088 | `admin` | `admin` | Dashboards e datasets de testes pré-carregados |
| **JupyterLab** | `8888` | http://localhost:8888 | Acesso direto | Sem senha | Mapeado no diretório `./notebooks` |
| **PostgreSQL** | `5432` | localhost:5432 | `postgres` | `postgres` | Portas mapeadas e bancos pré-criados (`airflow`, `superset`) |

---

## 4. Executando Transformações DBT Locais

Para rodar e testar os modelos do dbt analíticos (camadas Silver/Gold) manualmente no banco local, acesse o container do Airflow e ative o adaptador Postgres experimental requerido pelo dbt v2:
```bash
docker compose exec -e DBT_ALLOW_EXPERIMENTAL_ADAPTERS=true airflow dbt run --project-dir /opt/airflow/dags/dbt/core --profiles-dir /opt/airflow/dags/dbt/core
```

---

## 5. Inicialização de Bancos de Dados

Qualquer arquivo SQL colocado dentro do diretório `docker/postgres/` será executado de forma automática na primeira inicialização do container do banco de dados PostgreSQL. Utilize esta pasta para carregar definições de esquemas, tabelas e dados iniciais de novos projetos.

---

## 6. Estrutura do Repositório

```text
├── airflow/
│   ├── airflow.cfg             # Arquivo de configuração do Airflow
│   ├── dags/                   # DAGs de orquestração de tarefas (ex: conab_storage_monthly_sync_dag.py)
│   ├── helpers/                # Scripts Python auxiliares e conexões de rede
│   ├── plugins/                # Plugins e operadores customizados (ex: cliente_postgres.py)
│   └── templates/              # Modelos de e-mails ou consultas SQL
├── docker/
│   └── postgres/               # Scripts SQL de inicialização automática
├── docs/
│   └── architecture.md         # Manual detalhado de arquitetura e funcionamento
├── notebooks/                  # Diretório mapeado para o JupyterLab local
├── Dockerfile                  # customização do container do Airflow
├── Dockerfile.superset         # customização do container do Superset
├── docker-compose.yml          # Definição de execução dos containers
├── .env.example                # Modelo de variáveis de ambiente do projeto
├── Makefile                    # Automação de tarefas locais (setup, format, lint, test)
└── pyproject.toml              # Dependências de desenvolvimento controladas via Poetry
```
