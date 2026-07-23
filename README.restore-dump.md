# Subindo o projeto em outra máquina a partir de um dump

Este guia é só para o cenário de **levar o projeto já com dados prontos para
outra máquina/pasta**, sem precisar disparar as DAGs de ingestão no Airflow
e esperar o `dbt run` (o que depende de acesso de rede às fontes da
ONTL/ANTT e demora bem mais). Ele não substitui o `README.md` principal --
é um complemento específico para esse fluxo.

A ideia: alguém já rodou o pipeline completo numa máquina, gerou um dump do
Postgres (`pg_dump`) com os dados das camadas raw/silver/gold já
processados, e agora você só precisa restaurar esse dump numa instalação
nova. O `init_superset.py` (que já roda sozinho na inicialização do
container do Superset) reconstrói os 9 charts e o dashboard completo
sozinho, a partir dos dados restaurados -- não é preciso levar nem
reconfigurar nada do Superset manualmente.

---

## Pré-requisitos

* Docker e Docker Compose instalados.
* Git.
* O arquivo de dump do Postgres (ex: `postgres_data.dump`) na raiz do
  projeto, gerado com `pg_dump -F c` (formato *custom*).
* **Windows**: o `make` (se for usar a opção automatizada) precisa
  encontrar um `sh.exe` para rodar as receitas do Makefile -- ou rode os
  comandos de dentro do **Git Bash** (em vez do PowerShell), ou use a opção
  manual abaixo. O `Makefile.restore-dump` já vem configurado para apontar
  para o `sh.exe` do Git for Windows no caminho de instalação padrão
  (`C:\Program Files\Git\bin\sh.exe`); se o Git estiver instalado em outro
  lugar, ajuste essa linha no arquivo antes de rodar.
* **Só um ambiente por vez, por padrão**: as portas (`8080`, `8088`,
  `8888`, `5432`) são fixas no `docker-compose.yml`. Se você já tem outra
  cópia do projeto rodando na mesma máquina (mesmo que em pasta diferente),
  ela precisa estar parada primeiro (`docker compose down` na pasta dela) --
  caso contrário o `docker compose up` desta cópia nova vai falhar com erro
  de porta já alocada.

---

## Opção A -- Automatizada (`make`)

Depois de clonar o repositório (o dump precisa estar na pasta, com esse
nome, ou informado via `DUMP_FILE`):

```bash
make -f Makefile.restore-dump
```

Isso faz tudo de uma vez: cria o `.env` a partir do `.env.example` se ele
não existir, sobe os containers (`docker compose up -d --build`), espera o
Postgres ficar pronto, restaura o dump, e reinicia o Superset/Airflow para
recarregar o dashboard.

Se o arquivo de dump tiver outro nome:

```bash
make -f Makefile.restore-dump DUMP_FILE=outro_nome.dump
```

---

## Opção B -- Manual, passo a passo

Se preferir não usar `make` (ou estiver tendo problemas com ele no
Windows), os mesmos passos rodados manualmente:

1. **Clonar o repositório:**
   ```powershell
   git clone <url-do-repositorio> nome-da-pasta
   cd nome-da-pasta
   ```

2. **Criar o `.env`** (não vem no clone, está no `.gitignore`):
   ```powershell
   cp .env.example .env
   ```

3. **Subir os containers:**
   ```powershell
   docker compose up -d --build
   ```
   Demora um pouco na primeira vez (baixa imagens, instala dependências).
   Espera terminar e confirma que os 4 containers subiram (jupyter,
   postgres, airflow, superset) -- pode conferir com `docker ps`.

4. **Restaurar os dados** (o dump precisa estar nessa pasta, ex:
   `postgres_data.dump`):
   ```powershell
   docker compose cp ./postgres_data.dump postgres:/tmp/postgres_data.dump
   docker compose exec -e PGPASSWORD=postgres postgres pg_restore -U postgres -d postgres --clean --if-exists -1 /tmp/postgres_data.dump
   docker compose restart superset airflow
   ```

5. **Conferir o resultado:**
   Abre http://localhost:8088 (usuário `admin`, senha `admin`) e confere se
   o dashboard "Logística Ferroviária de Grãos - ANTT" aparece completo, com
   os 9 charts. O primeiro carregamento após o restart pode levar 30-60s
   enquanto o Superset termina de inicializar.

---

## Como gerar o dump (do lado de quem já tem os dados)

Rodado na pasta do projeto de origem, com os containers no ar:

```powershell
docker compose exec -e PGPASSWORD=postgres postgres pg_dump -U postgres -d postgres -F c -f /tmp/postgres_data.dump
docker compose cp postgres:/tmp/postgres_data.dump ./postgres_data.dump
```

Isso gera o arquivo `postgres_data.dump` na raiz do projeto, pronto para
ser commitado/enviado junto com o código.

---

## Problemas comuns

* **"port is already allocated"**: outro ambiente (deste projeto ou de uma
  cópia dele) já está rodando na máquina e segurando a porta. Rode
  `docker ps` para ver o que está ativo e `docker compose down` na pasta
  correspondente antes de tentar de novo.
* **"! foi inesperado neste momento." ao rodar `make`**: o Make no Windows
  não achou um `sh.exe` e caiu para o `cmd.exe`, que não entende a sintaxe
  do Makefile. Rode de dentro do Git Bash, ou use a Opção B (manual).
* **Dashboard aparece incompleto (menos de 9 charts) numa instalação
  nova**: normalmente indica que o `init_superset.py` não terminou de
  rodar ainda -- espera um pouco e recarrega a página, ou confere os logs
  com `docker compose logs superset --tail 50`.
