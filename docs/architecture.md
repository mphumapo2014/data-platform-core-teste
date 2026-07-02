# Guia de Arquitetura e Engenharia de Dados

Este documento descreve a infraestrutura técnica, as ferramentas utilizadas, a metodologia de arquitetura de dados e as diretrizes de funcionamento da plataforma em ambiente de desenvolvimento e produção.

---

## 1. Ferramentas e Utilidades

A plataforma unifica as seguintes tecnologias para cobrir o ciclo completo de engenharia, análise e consumo de dados:

### Apache Airflow (Versão 3.x)
O Apache Airflow 3.x é a ferramenta central de orquestração de dados. Ele gerencia a execução de fluxos de trabalho representados como Grafos Acíclicos Dirigidos (DAGs) utilizando a nova arquitetura FastAPI no API/Webserver e o Task SDK.
*   **Função**: Agendar tarefas, monitorar execuções, gerenciar retentativas (retries) e logs de erro.
*   **Segurança (JWT)**: A comunicação interna entre componentes do Airflow 3 é protegida por JWT (configurada via `AIRFLOW__API_AUTH__JWT_SECRET`).
*   **Gerenciador de Acesso**: Utiliza o `SimpleAuthManager` para fins de desenvolvimento (com credenciais lidas do arquivo `simple_auth_passwords.json`).
*   **Utilização**: Execução de scripts de extração, chamadas de API, processamento de arquivos e orquestração de modelos DBT.

### PostgreSQL (Versão 18-alpine)
O PostgreSQL 18-alpine é o banco de dados relacional oficial utilizado no ambiente de desenvolvimento local.
*   **Provisionamento Automático**: Inicializa automaticamente múltiplos bancos (`airflow` e `superset`) na primeira execução através do script `docker/postgres/init.sql`.
*   **Mapeamento de Volume**: Devido às mudanças de versionamento maior do PostgreSQL 18+, o volume persistente é montado em `/var/lib/postgresql` (ao invés do subdiretório `/data`) para compatibilidade com o cluster do banco.

### Apache Superset
O Apache Superset é a camada de Business Intelligence (BI) e visualização de dados.
*   **Função**: Conectar-se ao banco de dados relacional para expor dashboards interativos, gráficos e tabelas de controle. Possui a interface SQL Lab para consultas diretas.
*   **Utilização**: Consumo dos dados consolidados na camada final (Gold) por parte dos usuários e diretores.

### JupyterLab
O JupyterLab é o ambiente de desenvolvimento interativo focado em análise exploratória e prototipagem.
*   **Função**: Permitir a execução interativa de código Python em blocos (Notebooks), facilitando a inspeção de dados estruturados.
*   **Utilização**: Análise inicial das fontes de dados brutas e prototipagem de algoritmos de limpeza.

---

## 2. Arquitetura Medalhão (Medallion Architecture)

A estrutura lógica do banco de dados segue a arquitetura de dados em camadas (Bronze, Silver e Gold), garantindo rastreabilidade e consistência:

```
[Fontes de Dados] ---> (Camada BRONZE) ---> (Camada SILVER) ---> (Camada GOLD) ---> [Superset / Modelos]
  APIs, ZIPs, XLSX        Dados Brutos           Dados Limpos         Dados Agregados
```

### Bronze (Dados Brutos / Raw)
*   **Definição**: Área onde os dados das fontes de origem são depositados em seu estado original.
*   **Regra**: Nenhuma transformação é aplicada. Os nomes das colunas e os formatos de dados permanecem exatamente como recebidos da fonte (incluindo possíveis erros de digitação e nulos).
*   **Importância**: Permite reconstruir e reprocessar todas as etapas seguintes do pipeline a partir do dado original caso as regras de negócio mudem.

### Silver (Dados Limpos e Padronizados / Cleaned)
*   **Definição**: Camada onde o dado é limpo, padronizado, estruturado em tabelas relacionais e enriquecido.
*   **Processamentos**:
    *   Conversão de tipos de dados (tipos numéricos, datas de string para timestamp).
    *   Filtragem de registros incorretos ou duplicados.
    *   Normalização de textos utilizando algoritmos clássicos ou IA Generativa (ex: unificação de nomes de portos ou estações ferroviárias com grafias variantes).
    *   Cruzamento de referências geográficas com os códigos de municípios oficiais do IBGE.
*   **Resultado**: Tabelas com schemas rígidos e integridade referencial garantida.

### Gold (Agregações de Negócio / Curated)
*   **Definição**: Tabelas ou views agregadas prontas para consumo direto por ferramentas de BI (Superset) e modelos matemáticos.
*   **Processamentos**: Agrupamento por variáveis temporais (mês/ano) e espaciais (município, porto, UF) e cálculos de métricas acumuladas (volumes consolidados de fluxo por rota de escoamento, capacidade estática de portos vs. volume real movimentado).
*   **Importância**: Otimização de performance. Evita que o Superset precise computar milhões de linhas em tempo de execução, agilizando o carregamento de dashboards.

---

## 3. Orquestração das Transformações: DBT + Astronomer Cosmos

As transformações das camadas Silver e Gold são escritas em SQL utilizando o **dbt (data build tool)**. A integração com o Airflow é feita via **Astronomer Cosmos**, uma biblioteca que converte automaticamente cada modelo `.sql` do projeto dbt em uma task nativa do Airflow.

### Como funciona na prática

O fluxo completo de dados é orquestrado por três DAGs interdependentes:

```
DAG: antaq_port_vessels_daily_sync (@daily)
  └── Ingestão Bronze: chama a API ONTL e salva dados brutos no PostgreSQL

DAG: conab_storage_monthly_sync (@monthly)
  └── Ingestão Bronze: chama a API ONTL e salva dados brutos no PostgreSQL

DAG: dbt_silver_gold_run (@daily)
  ├── Aguarda antaq_port_vessels_daily_sync concluir (ExternalTaskSensor)
  ├── dbt run: stg_antaq_atracacoes (Silver)
  ├── dbt run: stg_conab_armazens (Silver)
  └── dbt run: port_storage_capacity_vs_vessels (Gold)
```

A DAG `dbt_silver_gold_run` utiliza um `ExternalTaskSensor` para aguardar a conclusão da ingestão da ANTAQ antes de iniciar. Como a CONAB é mensal, a DAG do DBT não aguarda por ela — quando a CONAB concluir sua execução mensal, o DBT irá processar os dados novos na próxima execução diária automaticamente.

### Por que Cosmos?

Sem o Cosmos, seria necessário manter manualmente a lista de modelos dbt na DAG do Airflow. Com o Cosmos, basta criar um novo arquivo `.sql` dentro de `airflow/dags/dbt/core/models/` e ele será descoberto e adicionado automaticamente como uma nova task no Airflow na próxima execução — sem nenhuma alteração no código da DAG.

### Adicionando novos modelos dbt

Para adicionar uma nova tabela Gold ou Silver ao pipeline:
1. Criar o arquivo SQL em `airflow/dags/dbt/core/models/silver/` ou `.../gold/`.
2. Usar `{{ ref('nome_do_modelo_dependente') }}` para declarar dependências.
3. Commitar e fazer push. O Cosmos detecta automaticamente o novo modelo e o integra ao Airflow.

---



## 3. Funcionamento em Ambiente de Produção

Em produção, o sistema difere do ambiente local em termos de infraestrutura, segurança e persistência:

*   **Execução Contínua**: Ao contrário da máquina local onde os containers são derrubados para liberar memória, o servidor de produção executa as imagens Docker em execução ininterrupta (24/7) para garantir que os agendamentos do Airflow ocorram nos horários programados.
*   **Segurança e Acesso**: O acesso à interface web do Airflow (porta 8080) e do Superset (porta 8088) no servidor de produção é restrito através de firewalls e acessível apenas via rede privada corporativa (VPN) com controle de credenciais individuais.
*   **Redundância e Backups**: Os volumes do PostgreSQL de produção são mapeados para storages redundantes com políticas automáticas de backup de dados.

---

## 4. Divisão de Responsabilidades: CI/CD vs. Orquestração

Para manter a integridade do código em produção, há uma separação estrita de atribuições entre o controle de versão e a execução das tarefas:

### GitHub Actions (CI/CD)
O GitHub Actions gerencia a **Integração Contínua (CI)** e a **Entrega Contínua (CD)** do projeto.
*   **Gatilho**: Ocorre a cada push/pull request no repositório GitHub.
*   **Ações**: Executa formatadores de código (Black, Ruff), análise estática de tipos (Mypy) e roda testes automatizados (Pytest). Se todos os testes passarem, o GitHub Actions copia as DAGs, plug-ins e auxiliares atualizados para o diretório de produção do servidor de Airflow.
*   **Limitação**: O GitHub Actions não executa as rotinas de ETL ou cargas de banco de dados.

### Apache Airflow (Orquestrador)
O Airflow gerencia a **execução e dependência das rotinas de processamento**.
*   **Gatilho**: Ocorre com base em agendamentos (Cron, intervalos de tempo) ou acionamentos manuais pela interface.
*   **Ações**: Executa de fato os scripts Python de ingestão, executa chamadas de APIs e consultas SQL no Postgres local. Ele roda consumindo a capacidade computacional do servidor de produção do laboratório.

---

## 5. Arquitetura para Raspagem de Dados (Scraping) e RPA

A execução de tarefas automatizadas de coleta de dados requer estratégias distintas com base no tipo de extração:

### Scraping Comum e Integração com APIs
Tarefas que consistem em chamadas HTTP simples (biblioteca `requests`), leitura de JSONs ou raspagem de tabelas HTML estruturadas (`BeautifulSoup`) rodam diretamente como tarefas normais (PythonOperators) dentro do container do Airflow, pois demandam pouca CPU e não necessitam de componentes visuais.

### Automação de Navegador (RPA com Selenium/Playwright)
Tarefas que precisam interagir com sites complexos sem APIs abertas, exigindo renderização de tela, preenchimento de formulários e simulação de cliques:
*   **Execução Headless**: Podem rodar diretamente nos containers do Airflow, desde que o Dockerfile do Airflow seja customizado para instalar os binários de navegadores (como Chromium) e seus respectivos webdrivers.
*   **Arquitetura via Trigger Remoto**: Para automações complexas que necessitam de interface gráfica ativa ou rodam em sistemas operacionais específicos (como servidores Windows dedicados), a boa prática é o script do RPA residir na máquina externa. O Airflow atua apenas enviando um gatilho de execução (via chamada de API ou comando SSH) e aguarda o encerramento do processo para ler os dados exportados.

---

## 6. Arquitetura de Ambientes e Executores

O projeto divide as definições de Docker Compose em três perfis arquiteturais distintos para otimização de recursos e isolamento de banco de dados:

### Desenvolvimento Local (`docker-compose.yml`)
*   **Finalidade**: Ambiente completo de codificação, teste de DAGs e exploração interativa.
*   **Composição**: Airflow (Standalone), PostgreSQL 18 local (com inicialização automática dos schemas de Airflow e Superset), Apache Superset e JupyterLab.
*   **Orquestração**: Executa em modo standalone integrado, facilitando testes e depuração em máquinas pessoais.

### Homologação / Staging (`docker-compose.staging.yml`)
*   **Finalidade**: Validação final de pipelines com fontes reais de homologação.
*   **Composição**: Apenas o container do Airflow (executando em modo standalone).
*   **Arquitetura**: **Sem banco de dados local**. Conecta-se a um banco de dados relacional PostgreSQL externo e gerenciado através das variáveis de conexão declaradas no arquivo `.env`.

### Produção (`docker-compose.prod.yml`)
*   **Finalidade**: Execução contínua, estável e otimizada dos fluxos de dados corporativos.
*   **Composição**: Airflow segmentado em três serviços independentes:
    1.  `airflow-webserver`: Interface do usuário FastAPI.
    2.  `airflow-scheduler`: Orquestrador e agendador de DAGs.
    3.  `airflow-triggerer`: Executor assíncrono de triggers adiáveis.
*   **Executor Otimizado (LocalExecutor)**: As tarefas de produção rodam em paralelo no container do Scheduler usando o `LocalExecutor`. Isso **elimina** a necessidade de subir containers adicionais de fila (como Redis) e workers distribuídos (Celery Workers), garantindo economia de CPU/RAM significativos no servidor e evitando travamentos por sobrecarga.
*   **Arquitetura**: **Sem banco de dados local**, conectando-se a instâncias externas resilientes.

---

### Gerenciamento de Credenciais e Segurança (Airflow 3)

O Apache Airflow 3 introduziu o `SimpleAuthManager` como gerenciador de segurança padrão para facilitar a inicialização. A gestão de credenciais difere significativamente entre os ambientes:

#### 1. Credenciais no Desenvolvimento Local
*   **Mecanismo**: O `SimpleAuthManager` armazena as credenciais em formato JSON simples em disco.
*   **Configuração**: Mapeamos o arquivo local `airflow/simple_auth_passwords.json` para dentro do container e definimos a variável `AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_PASSWORDS_FILE` apontando para ele.
*   **Usuários e Perfis**: Os usuários aceitos pelo sistema são declarados na variável `AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_USERS`. No ambiente local, os usuários `admin` e `airflow` são registrados com o papel de administradores (`admin`).
*   **Credenciais Padrão**:
    *   `admin` / `admin`
    *   `airflow` / `airflow`

#### 2. Credenciais em Staging e Produção
*   **Senhas Personalizadas**: **Nunca utilize as credenciais padrão do ambiente local no staging ou produção.**
*   **Configuração**: Para definir senhas seguras sem expor dados no código, você deve:
    1. Modificar a variável `AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_USERS` no arquivo `.env` do respectivo servidor para registrar os nomes de usuários reais e seus perfis (ex: `usuario_prod:admin,analista:viewer`).
    2. Modificar o arquivo JSON de senhas no servidor apontado por `AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_PASSWORDS_FILE` com as senhas complexas e de alta entropia para esses usuários.
*   **Migração para Autenticação Corporativa (Recomendado para Produção)**:
    Para ambientes produtivos robustos com múltiplos acessos de usuários, o `SimpleAuthManager` não é recomendado devido à limitação de senhas em texto puro. Nesses casos, deve-se alternar para o **`FabAuthManager`** (Flask AppBuilder Auth Manager) para armazenamento criptografado no banco de dados, ou um gerenciador OAuth/OIDC externo (como Keycloak ou Google OAuth) configurando a chave `auth_manager` na seção `[core]` do `airflow.cfg`.
