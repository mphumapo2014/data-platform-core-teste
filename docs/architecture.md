# Guia de Arquitetura e Engenharia de Dados

Este documento descreve a infraestrutura técnica, as ferramentas utilizadas, a metodologia de arquitetura de dados e as diretrizes de funcionamento da plataforma em ambiente de desenvolvimento e produção.

---

## 1. Ferramentas e Utilidades

A plataforma unifica três ferramentas principais para cobrir o ciclo completo de engenharia, análise e consumo de dados:

### Apache Airflow
O Apache Airflow é a ferramenta central de orquestração de dados. Ele não realiza o armazenamento dos dados, mas gerencia a execução de fluxos de trabalho representados como Grafos Acíclicos Dirigidos (DAGs).
*   **Função**: Agendar tarefas, monitorar execuções, tratar dependências, gerenciar retentativas (retries) em caso de falha de rede ou de sistema, e centralizar logs de erro.
*   **Utilização**: Execução de scripts de extração, chamadas de API, processamento de arquivos XLSX/CSV e cargas no banco de dados relacional.

### Apache Superset
O Apache Superset é a camada de Business Intelligence (BI) e visualização de dados.
*   **Função**: Conectar-se ao banco de dados relacional para expor dashboards interativos, gráficos de fluxo, tabelas de controle e mapas georreferenciados. Possui uma interface SQL Lab que permite a analistas executar consultas diretamente no banco sem necessidade de clientes externos.
*   **Utilização**: Consumo dos dados consolidados na camada final (Gold) por parte dos usuários e diretores para tomada de decisão.

### JupyterLab
O JupyterLab é o ambiente de desenvolvimento interativo focado em análise exploratória e prototipagem.
*   **Função**: Permitir a execução interativa de código Python em blocos (Notebooks), facilitando a inspeção imediata de dados estruturados.
*   **Utilização**: Análise inicial das fontes de dados brutas, desenvolvimento de modelos econométricos e prototipagem de algoritmos de limpeza (como processamento de linguagem natural e IA generativa) antes de integrá-los como DAGs do Airflow.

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
