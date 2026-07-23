import logging
import time
import requests
from typing import Any, Dict, List

class ClientONTL:
    """
    Client for interacting with the Observatorio Nacional de Transporte e Logistica (ONTL) APIs.
    Based on endpoints documented at: https://ontl.infrasa.gov.br/dados/consulta-a-base-de-dados/
    """
    BASE_URL = "https://ontl-apim.infrasa.gov.br/api/public/datasets"
    DEFAULT_PER_PAGE = 100
    DEFAULT_TIMEOUT = 30
    MAX_RETRIES = 3
    RETRY_BACKOFF_SECONDS = 5

    def __init__(self, token: str | None = None) -> None:
        self.token = token
        self.headers = {
            "Accept": "application/json",
            "Content-Type": "application/json"
        }
        if token:
            self.headers["Authorization"] = f"Bearer {token}"
        logging.info("[ClientONTL] Initialized client for ONTL API.")

    def _get_dataset(
        self,
        endpoint: str,
        params: dict | None = None,
        order_by: str | None = None,
    ) -> List[Dict[str, Any]]:
        """Fetch a full dataset from the ONTL API for the given endpoint,
        transparently paginating through every page. Falls back to a mock
        dataset if the endpoint is explicitly flagged as fake, or if the
        live request fails after retries."""
        if endpoint.endswith("_fake"):
            logging.info(f"[ClientONTL] Endpoint {endpoint} is flagged as mock; using mock dataset.")
            return self._get_mock_dataset(endpoint)

        try:
            return self._fetch_all_pages(endpoint, params=params, order_by=order_by)
        except Exception as e:
            logging.warning(
                f"[ClientONTL] Failed to fetch live data for dataset {endpoint}: {e}. "
                f"Falling back to mock dataset."
            )
            return self._get_mock_dataset(endpoint)

    def _fetch_all_pages(
        self,
        endpoint: str,
        params: dict | None = None,
        order_by: str | None = None,
        per_page: int = DEFAULT_PER_PAGE,
    ) -> List[Dict[str, Any]]:
        """Iterates every page of a paginated ONTL dataset endpoint and
        concatenates the results. The ONTL API requires at least one filter
        (e.g. int_ano) on every call; without it, it returns
        {"error": "..."} instead of data, which is raised here explicitly
        instead of being silently swallowed."""
        url = f"{self.BASE_URL}/{endpoint}"
        base_params: Dict[str, Any] = dict(params or {})
        if order_by:
            base_params.setdefault("order_by", order_by)
            base_params.setdefault("order_dir", "asc")

        all_records: List[Dict[str, Any]] = []
        page = 1

        while True:
            page_params = {**base_params, "per_page": per_page, "page": page}
            logging.info(f"[ClientONTL] Fetching {endpoint} page {page} from {url} with params {page_params}...")
            data = self._request_with_retry(url, page_params, endpoint)

            if isinstance(data, dict) and "error" in data:
                raise ValueError(
                    f"ONTL API error for {endpoint} (page {page}): {data['error']} | params: {page_params}"
                )

            records = data if isinstance(data, list) else data.get("data", data.get("results", []))
            if not records:
                logging.info(
                    f"[ClientONTL] {endpoint}: no records on page {page} — extraction complete "
                    f"({len(all_records)} records total)."
                )
                break

            all_records.extend(records)
            logging.info(
                f"[ClientONTL] {endpoint}: page {page} -> {len(records)} records "
                f"(total {len(all_records)})."
            )

            if len(records) < per_page:
                break
            page += 1

        return all_records

    # 429 gets its own, much more patient retry budget: confirmed 2026-07-19
    # that repeated historical-backfill runs against antt_movimentacaocarga
    # (a high-volume, many-pages-per-year endpoint) triggered real rate
    # limiting from the ONTL API. The generic 3-retry/5s budget below exists
    # for transient network blips, not for "the server is telling us to slow
    # down" -- exhausting it on a 429 used to silently fall through to
    # _get_dataset's mock-data fallback, which looked identical to a
    # genuinely empty year in the logs. That's misleading, so 429 is retried
    # separately, honoring the server's Retry-After header when present.
    MAX_RETRIES_429 = 6
    RETRY_BACKOFF_429_SECONDS = 30

    def _request_with_retry(self, url: str, params: dict, endpoint: str) -> Any:
        """Performs a GET request with retry + backoff on transient network
        errors, and a separate, longer retry budget specifically for 429
        (rate limit) responses."""
        last_exc: Exception | None = None
        attempt_429 = 0
        attempt = 0
        while True:
            attempt += 1
            try:
                response = requests.get(url, headers=self.headers, params=params, timeout=self.DEFAULT_TIMEOUT)
                response.raise_for_status()
                return response.json()
            except requests.HTTPError as exc:
                last_exc = exc
                if exc.response is not None and exc.response.status_code == 429:
                    attempt_429 += 1
                    if attempt_429 >= self.MAX_RETRIES_429:
                        break
                    retry_after = exc.response.headers.get("Retry-After")
                    wait_seconds = float(retry_after) if retry_after else self.RETRY_BACKOFF_429_SECONDS
                    logging.warning(
                        f"[ClientONTL] {endpoint}: rate limited (429), attempt "
                        f"{attempt_429}/{self.MAX_RETRIES_429}. Waiting {wait_seconds}s before retrying..."
                    )
                    time.sleep(wait_seconds)
                    continue
                if attempt > self.MAX_RETRIES:
                    break
                logging.warning(
                    f"[ClientONTL] {endpoint}: request failed (attempt {attempt}/{self.MAX_RETRIES}): {exc}. "
                    f"Retrying in {self.RETRY_BACKOFF_SECONDS}s..."
                )
                time.sleep(self.RETRY_BACKOFF_SECONDS)
            except (requests.ConnectionError, requests.Timeout) as exc:
                last_exc = exc
                if attempt > self.MAX_RETRIES:
                    break
                logging.warning(
                    f"[ClientONTL] {endpoint}: request failed (attempt {attempt}/{self.MAX_RETRIES}): {exc}. "
                    f"Retrying in {self.RETRY_BACKOFF_SECONDS}s..."
                )
                time.sleep(self.RETRY_BACKOFF_SECONDS)
        assert last_exc is not None
        raise last_exc

    def _get_mock_dataset(self, endpoint: str) -> List[Dict[str, Any]]:
        """Generates realistic mock data for ONTL datasets if offline or unauthorized."""
        if endpoint == "conab_precosfretegras_fake":
            # Preço do frete em grão de acordo com a origem e destino, por mês e por rota de escoamento
            return [
                {
                    "mes_ano": "2026-05-01",
                    "origem_municipio_ibge": 5107909, # Sorriso - MT
                    "destino_municipio_ibge": 1504709, # Miritituba - PA
                    "produto": "Soja",
                    "rota_escoamento": "Sorriso/MT -> Porto de Miritituba/PA (BR-163)",
                    "preco_frete_t": 185.50
                },
                {
                    "mes_ano": "2026-05-01",
                    "origem_municipio_ibge": 5107909, # Sorriso - MT
                    "destino_municipio_ibge": 3304557, # Porto de Rio de Janeiro - RJ
                    "produto": "Milho",
                    "rota_escoamento": "Sorriso/MT -> Porto do Rio de Janeiro/RJ",
                    "preco_frete_t": 290.00
                },
                {
                    "mes_ano": "2026-05-01",
                    "origem_municipio_ibge": 5006002, # Nova Alvorada do Sul - MS
                    "destino_municipio_ibge": 3548506, # Porto de Santos - SP
                    "produto": "Soja",
                    "rota_escoamento": "Nova Alvorada do Sul/MS -> Porto de Santos/SP",
                    "preco_frete_t": 142.20
                }
            ]
        elif endpoint == "conab_qtdcapacidarmazenmunicipio":
            # Quantidade e capacidade estática dos armazéns por município
            return [
                {
                    "int_idaqtdcapacidarmazenmunicipio": 1,
                    "vhr_mes": "Fevereiro",
                    "int_ano": 2024,
                    "int_codigoibgeregiao": 5,
                    "vhr_siglaregiao": "CO",
                    "vhr_nomeregiao": "Centro-Oeste",
                    "int_codigoibgeuf": 52,
                    "vhr_uf": "GO",
                    "int_codigoibgemunicipio": 5200100,
                    "vhr_municipio": "ABADIÂNIA",
                    "int_quantidade": 1,
                    "int_capacidadeestatica": 3580,
                    "dtt_etlultimaalteracao": "2021-03-25 09:05:04.107",
                    "dtt_etlcarga": "2025-03-26 15:18:00.746",
                    "vhr_etlname": "STGxODS-CONAB_238_Quantidade e Capacidade Estática dos Armazéns por Município.ktr"
                },
                {
                    "int_idaqtdcapacidarmazenmunicipio": 2,
                    "vhr_mes": "Fevereiro",
                    "int_ano": 2024,
                    "int_codigoibgeregiao": 5,
                    "vhr_siglaregiao": "CO",
                    "vhr_nomeregiao": "Centro-Oeste",
                    "int_codigoibgeuf": 51,
                    "vhr_uf": "MT",
                    "int_codigoibgemunicipio": 5107909,
                    "vhr_municipio": "SORRISO",
                    "int_quantidade": 42,
                    "int_capacidadeestatica": 850000,
                    "dtt_etlultimaalteracao": "2026-06-01 00:00:00.000",
                    "dtt_etlcarga": "2026-06-01 00:00:00.000",
                    "vhr_etlname": "STGxODS-CONAB_238_Quantidade e Capacidade Estática dos Armazéns por Município.ktr"
                }
            ]
        elif endpoint == "antaq_atracacaoembarcacao":
            # Atracações de embarcações
            return [
                {
                    "int_idaatracacaoembarcacao": 83390,
                    "int_idatracacao": 1435434,
                    "vhr_cdtup": "BRPA017",
                    "vhr_idberco": "BRPA0174201",
                    "vhr_berco": "01",
                    "vhr_porto_atracacao": "TUP Bertolini - Santarém",
                    "vhr_apelido_instalacaoportuaria": "Porto Bertolini STM",
                    "vhr_complexoportuario": "Santarém",
                    "vhr_tipodaautoridadeportuaria": "Terminal Autorizado",
                    "dte_dataatracacaoo": "02/03/2024",
                    "dte_datachegada": "02/03/2024",
                    "dte_datadesatracacao": "02/03/2024",
                    "dte_datainiciooperacao": "02/03/2024",
                    "dte_dataterminooperacao": "02/03/2024",
                    "int_ano": 2024,
                    "vhr_mes": "mar",
                    "vhr_tipodeoperacao": "Movimentação da Carga",
                    "vhr_tipodenavegacaodaatracacao": "Interior",
                    "int_nacionalidadedoarmador": 1,
                    "int_flagmcoperacaoatracacao": 1,
                    "vhr_terminal": "TUP Bertolini - Santarém",
                    "int_codigoibgemunicipio": 1506807,
                    "vhr_nomemunicipio": "Santarém",
                    "int_codigoibgeuf": 15,
                    "vhr_siglauf": "PA",
                    "int_codigoibgeregiao": 1,
                    "vhr_regiao": "Norte",
                    "vhr_ncapitania": "0210316268",
                    "vhr_nimo": "Sem Informação",
                    "dtt_etlultimaalteracao": "2021-03-25 09:05:04.107",
                    "dtt_etlcarga": "2025-08-11 09:48:07.657",
                    "vhr_etlname": "STGxODS-ANTAQ-292_AtracacaoEmbarcacao.ktr"
                }
            ]
        elif endpoint == "ontl_rodovias_snv_fake":
            # Quilômetros de rodovias federais por tipo e por estado (SNV)
            return [
                {
                    "rodovia_id": "BR-163",
                    "uf": "MT",
                    "tipo_pista": "Pista Simples",
                    "extensao_km": 850.50,
                    "situacao": "Pavimentada"
                },
                {
                    "rodovia_id": "BR-163",
                    "uf": "PA",
                    "tipo_pista": "Pista Simples",
                    "extensao_km": 720.20,
                    "situacao": "Pavimentada"
                },
                {
                    "rodovia_id": "BR-364",
                    "uf": "MT",
                    "tipo_pista": "Pista Dupla",
                    "extensao_km": 240.00,
                    "situacao": "Duplicada"
                }
            ]
        elif endpoint == "ontl_terminais_ferroviarios_fake":
            # Terminais das linhas ferroviárias
            return [
                {
                    "nome_terminal": "Terminal Rondonópolis",
                    "ferrovia_id": "RMN",
                    "municipio_ibge": 5107602, # Rondonópolis - MT
                    "latitude": -16.4678,
                    "longitude": -54.6389,
                    "capacidade_estatica_t": 150000.00
                },
                {
                    "nome_terminal": "Terminal Anápolis",
                    "ferrovia_id": "FCA",
                    "municipio_ibge": 5201108, # Anápolis - GO
                    "latitude": -16.3286,
                    "longitude": -48.9534,
                    "capacidade_estatica_t": 80000.00
                }
            ]
        elif endpoint == "ontl_emissoes_transportes_fake":
            # Emissões poluentes por modos de transporte
            return [
                {"ano": 2025, "modo_transporte": "Rodoviário", "gas_poluente": "Dióxido de carbono (CO2)", "volume_emissoes_t": 98450000.00},
                {"ano": 2025, "modo_transporte": "Ferroviário", "gas_poluente": "Dióxido de carbono (CO2)", "volume_emissoes_t": 8450000.00},
                {"ano": 2025, "modo_transporte": "Aquaviário", "gas_poluente": "Dióxido de carbono (CO2)", "volume_emissoes_t": 5320000.00}
            ]
        return []

    def get_grain_freights(self) -> List[Dict[str, Any]]:
        """Fetch Grain Freights (Dataset-1017)."""
        return self._get_dataset("conab_precosfretegras_fake")

    def get_warehouse_capacities(self, ano: int = 2024) -> List[Dict[str, Any]]:
        """Fetch conab_qtdcapacidarmazenmunicipio (Dataset-898)."""
        return self._get_dataset(
            "conab_qtdcapacidarmazenmunicipio",
            {"int_ano": ano},
            order_by="int_idaqtdcapacidarmazenmunicipio",
        )

    def get_port_vessels(self, ano: int = 2024) -> List[Dict[str, Any]]:
        """Fetch antaq_atracacaoembarcacao (Dataset-896)."""
        return self._get_dataset(
            "antaq_atracacaoembarcacao",
            {"int_ano": ano},
            order_by="int_idaatracacaoembarcacao",
        )

    def get_highway_extensions(self) -> List[Dict[str, Any]]:
        """Fetch SNV Highway Extensions (Dataset-820)."""
        return self._get_dataset("ontl_rodovias_snv_fake")

    def get_railway_terminals(self, ano: int = 2024) -> List[Dict[str, Any]]:
        """Fetch antt_terminalferroviario (Dataset-826): railway terminals per
        station, with static wagon/TU capacity and average load/unload times.
        Upgraded from the previous mock-only implementation to hit the real
        ONTL endpoint, which requires the mandatory int_ano filter."""
        return self._get_dataset(
            "antt_terminalferroviario",
            {"int_ano": ano},
            order_by="int_idaterminalferroviario",
        )

    def get_transport_emissions(self) -> List[Dict[str, Any]]:
        """Fetch Pollutant Emissions by Transport Mode (Dataset-1025)."""
        return self._get_dataset("ontl_emissoes_transportes_fake")

    def get_railway_cargo_movement(self, ano: int = 2024) -> List[Dict[str, Any]]:
        """Fetch antt_movimentacaocarga (Dataset-870): station-to-station
        railway cargo movement by merchandise, with TU/TKU volumes.
        Note: the real ONTL API requires a temporal filter on every call
        (int_ano), otherwise it returns an error instead of data."""
        return self._get_dataset(
            "antt_movimentacaocarga",
            {"int_ano": ano},
            order_by="int_idamovimentacaocarga",
        )

    def get_railway_cargo_composition(self, ano: int = 2024) -> List[Dict[str, Any]]:
        """Fetch vw_anuario_ferrocargastransp (Anuário ONTL): annual share (%)
        of main cargo groups transported by railway (agricultural bulk vs.
        iron ore vs. others). One row per year."""
        return self._get_dataset(
            "vw_anuario_ferrocargastransp",
            {"int_ano": ano},
            order_by="int_ano",
        )

    def get_railway_annual_production(self, ano: int = 2024) -> List[Dict[str, Any]]:
        """Fetch vw_anuario_ferrotranspproducao (Anuário ONTL): total annual
        railway transport production (TU/TKU). One row per year."""
        return self._get_dataset(
            "vw_anuario_ferrotranspproducao",
            {"int_ano": ano},
            order_by="int_ano",
        )

    def get_railway_port_operations(self, ano: int = 2024) -> List[Dict[str, Any]]:
        """Fetch vw_anuario_ferrooperacaoportos (Anuário ONTL): annual railway
        operation towards ports, per railway (loaded/return TU). One row per
        year + railway."""
        return self._get_dataset(
            "vw_anuario_ferrooperacaoportos",
            {"int_ano": ano},
            order_by="int_ano",
        )

    def get_railway_bulk_movement(self, ano: int = 2024) -> List[Dict[str, Any]]:
        """Fetch vw_anuario_movtranspferroviario (Anuário ONTL): annual
        non-agricultural solid bulk movement by railway (TU). One row per
        year."""
        return self._get_dataset(
            "vw_anuario_movtranspferroviario",
            {"int_ano": ano},
            order_by="int_ano",
        )

    def get_railway_grain_transport(self, ano: int = 2024) -> List[Dict[str, Any]]:
        """Fetch vw_anuario_ferrotranspmilhosoja (Anuário ONTL): annual
        soybean, corn and soybean meal volumes transported by railway. One
        row per year — directly relevant to the grain corridor analysis."""
        return self._get_dataset(
            "vw_anuario_ferrotranspmilhosoja",
            {"int_ano": ano},
            order_by="int_ano",
        )

    def get_railway_grain_port_destination(self, ano: int = 2024) -> List[Dict[str, Any]]:
        """Fetch vw_anuario_transpsojamilhoinstportuarias (Anuário ONTL):
        annual soybean+corn tonnage reaching port facilities nationally,
        split by modal (railway/inland waterway/highway).
        SCHEMA VALIDATED 2026-07-20 against a live sample: despite the
        method/dataset name, this endpoint has NO origin/destination or
        per-port breakdown -- it returns one row per year with columns
        int_ano, vhr_ferroviario, flt_navinterior, flt_rodoviario only.
        It is therefore NOT a source for the railway Origin-Destination
        matrix (see antt_movimentacaocarga / get_railway_cargo_movement for
        that -- it has real station-to-station origin/destination data).
        Also confirmed live: the API returns 2-7 duplicate identical rows
        per year; deduplicated downstream in the Silver layer."""
        return self._get_dataset(
            "vw_anuario_transpsojamilhoinstportuarias",
            {"int_ano": ano},
            order_by="int_ano",
        )

    def get_train_movements(self, ano: int = 2024) -> List[Dict[str, Any]]:
        """Fetch antt_movimentotrensdecarga (ONTL): number of cargo trains
        moved per railway/month."""
        return self._get_dataset(
            "antt_movimentotrensdecarga",
            {"int_ano": ano},
            order_by="int_idamovimentotrensdecarga",
        )

    def get_railway_transport_summary(self, ano: int = 2024) -> List[Dict[str, Any]]:
        """Fetch resenha_transporteferroviario (ONTL): monthly railway
        transport summary (\"resenha\"), cargo volume by merchandise group."""
        return self._get_dataset(
            "resenha_transporteferroviario",
            {"int_ano": ano},
            order_by="int_idatransporteferroviario",
        )

    def get_railway_max_speed(self, ano: int = 2024) -> List[Dict[str, Any]]:
        """Fetch authorized maximum train speed per railway line segment,
        combining the two ONTL endpoints for loaded and empty trains
        (antt_velocidademaximatremcarregado / antt_velocidademaximatremvazio)
        into a single tagged list via a "tipo_trem" field."""
        loaded = self._get_dataset(
            "antt_velocidademaximatremcarregado",
            {"int_ano": ano},
            order_by="int_idavelocidademaximatremcarregado",
        )
        for rec in loaded:
            rec["tipo_trem"] = "carregado"
            # Unified key: the two source endpoints each have their own ID
            # column in a separate namespace; this gives callers a single,
            # reliable, always-populated field to upsert on.
            rec["id_velocidade_registro"] = rec.get("int_idavelocidademaximatremcarregado")

        empty = self._get_dataset(
            "antt_velocidademaximatremvazio",
            {"int_ano": ano},
            order_by="int_idavelocidademediatremvazio",
        )
        for rec in empty:
            rec["tipo_trem"] = "vazio"
            rec["id_velocidade_registro"] = rec.get("int_idavelocidademediatremvazio")

        return loaded + empty
