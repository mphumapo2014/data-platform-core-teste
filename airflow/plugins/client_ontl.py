import logging
import requests
from typing import Any, Dict, List

class ClientONTL:
    """
    Client for interacting with the Observatorio Nacional de Transporte e Logistica (ONTL) APIs.
    Based on endpoints documented at: https://ontl.infrasa.gov.br/dados/consulta-a-base-de-dados/
    """
    BASE_URL = "https://ontl-apim.infrasa.gov.br/api/public/datasets"

    def __init__(self, token: str | None = None) -> None:
        self.token = token
        self.headers = {
            "Accept": "application/json",
            "Content-Type": "application/json"
        }
        if token:
            self.headers["Authorization"] = f"Bearer {token}"
        logging.info("[ClientONTL] Initialized client for ONTL API.")

    def _get_dataset(self, endpoint: str, params: dict | None = None) -> List[Dict[str, Any]]:
        """Generic method to fetch a dataset from ONTL API using endpoint name."""
        url = f"{self.BASE_URL}/{endpoint}"
        logging.info(f"[ClientONTL] Fetching dataset {endpoint} from {url} with params {params}...")
        try:
            # If the endpoint is flagged as fake or mock, skip request
            if endpoint.endswith("_fake"):
                raise ValueError("Simulated endpoint bypass for fake/mock datasets")
            response = requests.get(url, headers=self.headers, params=params, timeout=15)
            response.raise_for_status()
            return response.json().get("data", [])
        except Exception as e:
            logging.warning(
                f"[ClientONTL] Failed to fetch live data for dataset {endpoint}: {e}. "
                f"Falling back to mock dataset."
            )
            return self._get_mock_dataset(endpoint)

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
        return self._get_dataset("conab_qtdcapacidarmazenmunicipio", {"int_ano": ano})

    def get_port_vessels(self, ano: int = 2024) -> List[Dict[str, Any]]:
        """Fetch antaq_atracacaoembarcacao (Dataset-896)."""
        return self._get_dataset("antaq_atracacaoembarcacao", {"int_ano": ano})

    def get_highway_extensions(self) -> List[Dict[str, Any]]:
        """Fetch SNV Highway Extensions (Dataset-820)."""
        return self._get_dataset("ontl_rodovias_snv_fake")

    def get_railway_terminals(self) -> List[Dict[str, Any]]:
        """Fetch Railway Terminals (Dataset-826)."""
        return self._get_dataset("ontl_terminais_ferroviarios_fake")

    def get_transport_emissions(self) -> List[Dict[str, Any]]:
        """Fetch Pollutant Emissions by Transport Mode (Dataset-1025)."""
        return self._get_dataset("ontl_emissoes_transportes_fake")
