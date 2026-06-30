# Data Platform Core

Este repositório contém a infraestrutura básica unificada de DataOps desenvolvida pela **LAMFO UNB**. O ecossistema é projetado de forma modular e genérica para servir como base (template/boilerplate) para orquestração, processamento e visualização de dados em múltiplos projetos.

A stack local é composta por:
1.  **Apache Airflow 2.8.1** (executado em modo `standalone` para desenvolvimento ágil).
2.  **PostgreSQL 15** (banco de dados relacional e data warehouse local).
3.  **Apache Superset** (ferramenta de BI e dashboards conectada ao Postgres).
4.  **Jupyter Lab** (ambiente de notebooks interativos para análises e modelagem).

---

## 🚀 Como Executar Localmente

### Pré-requisitos
*   [Docker](https://docs.docker.com/get-docker/) e [Docker Compose](https://docs.docker.com/compose/install/) instalados.
*   [Poetry](https://python-poetry.org/) instalado localmente (`pipx install poetry==1.8.5` recomendado) para gerenciamento de dependências e ambiente virtual do Python.

### Inicialização Rápida
1.  Configure as variáveis de ambiente a partir do template padrão:
    ```bash
    cp local.env .env
    ```
2.  Suba os serviços via Docker Compose e inicialize as conexões do Airflow utilizando o `Makefile`:
    ```bash
    make setup
    ```

Isso irá:
*   Instalar dependências de desenvolvimento do Python usando o Poetry.
*   Construir e rodar as imagens do Airflow, PostgreSQL, Superset e Jupyter em background.
*   Inicializar o banco de dados do Airflow e configurar a conexão `postgres_default` automática.

---

## 🛠️ Portas dos Serviços Locais

Após subir os containers, você poderá acessar as seguintes interfaces locais:

| Serviço | Porta Local | URL de Acesso | Usuário Padrão | Senha Padrã |
| :--- | :--- | :--- | :--- | :--- |
| **Apache Airflow** | `8080` | [http://localhost:8080](http://localhost:8080) | `airflow` | `airflow` |
| **Apache Superset** | `8088` | [http://localhost:8088](http://localhost:8088) | `admin` | `admin` |
| **Jupyter Lab** | `8888` | [http://localhost:8888](http://localhost:8888) | *(Acesso direto sem token)* | |
| **PostgreSQL** | `5432` | `localhost:5432` | `postgres` | `postgres` |

---

## 🗃️ Inicialização Automática do Banco (Postgres)

Você pode adicionar scripts SQL em `docker/postgres/` para inicializar tabelas e schemas automaticamente quando o container do banco de dados subir pela primeira vez. 

Qualquer arquivo `.sql` colocado dentro de `docker/postgres/` será executado na inicialização.
