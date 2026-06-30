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
1.  Crie o arquivo de configuração de variáveis de ambiente local a partir do modelo básico:
    ```bash
    cp local.env .env
    ```
2.  Construa as imagens, inicialize o banco de dados e as conexões do Airflow utilizando o Makefile:
    ```bash
    make setup
    ```

---

## 3. Portas dos Serviços Locais

Após a inicialização do Docker Compose, os serviços estarão acessíveis nas seguintes portas:

| Serviço | Porta Local | URL de Acesso | Usuário Padrão | Senha Padrão |
| :--- | :--- | :--- | :--- | :--- |
| **Apache Airflow** | `8080` | http://localhost:8080 | `airflow` | `airflow` |
| **Apache Superset** | `8088` | http://localhost:8088 | `admin` | `admin` |
| **JupyterLab** | `8888` | http://localhost:8888 | Acesso direto | Sem senha |
| **PostgreSQL** | `5432` | localhost:5432 | `postgres` | `postgres` |

---

## 4. Inicialização de Bancos de Dados

Qualquer arquivo SQL colocado dentro do diretório `docker/postgres/` será executado de forma automática na primeira inicialização do container do banco de dados PostgreSQL. Utilize esta pasta para carregar definições de esquemas, tabelas e dados iniciais de novos projetos.

---

## 5. Estrutura do Repositório

```text
├── airflow/
│   ├── airflow.cfg             # Arquivo de configuração do Airflow
│   ├── dags/                   # DAGs de orquestração de tarefas (ex: sample_dag.py)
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
├── local.env                   # Modelo de variáveis de ambiente local
├── Makefile                    # Automação de tarefas locais (setup, format, lint, test)
└── pyproject.toml              # Dependências de desenvolvimento controladas via Poetry
```
