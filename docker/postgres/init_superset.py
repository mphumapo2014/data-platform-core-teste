import json
import logging
import sys
from superset.app import create_app

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("init_superset")

logger.info("Starting Superset dashboard initialization...")

try:
    app = create_app()
    app.app_context().push()
except Exception as e:
    logger.error(f"Failed to initialize Superset app context: {e}")
    sys.exit(1)

from superset import db
from superset.models.core import Database
from superset.connectors.sqla.models import SqlaTable
from superset.models.slice import Slice
from superset.models.dashboard import Dashboard

# 1. Create Database connection
database_name = "Local DW"
sqlalchemy_uri = "postgresql://postgres:postgres@postgres:5432/postgres"

d = db.session.query(Database).filter_by(database_name=database_name).first()
if not d:
    logger.info(f"Creating database connection: {database_name}...")
    d = Database(database_name=database_name, sqlalchemy_uri=sqlalchemy_uri)
    db.session.add(d)
    db.session.commit()
    logger.info("Database connection created.")
else:
    logger.info(f"Database connection {database_name} already exists.")

# 2. Create Dataset (SqlaTable)
# Gold table columns:
#   municipio_ibge, municipio_nome, uf, ano,
#   total_armazens, total_capacidade_estatica_t,
#   total_atracacoes_portuarias, tempo_espera_navio_medio_dias, tempo_operacao_navio_medio_dias
table_name = "port_storage_capacity_vs_vessels"
schema = "public_gold"

t = db.session.query(SqlaTable).filter_by(table_name=table_name, schema=schema).first()
if not t:
    logger.info(f"Creating dataset for table: {schema}.{table_name}...")
    t = SqlaTable(table_name=table_name, schema=schema, database_id=d.id)
    db.session.add(t)
    db.session.commit()
    logger.info("Dataset created.")
else:
    logger.info(f"Dataset {schema}.{table_name} already exists.")

# Always ensure metadata is loaded
try:
    t.fetch_metadata()
    db.session.commit()
    logger.info("Dataset metadata fetched successfully.")
except Exception as ex:
    logger.warning(f"Could not fetch metadata (table might not exist yet): {ex}")

# 3. Create Chart: table visualization grouping by municipality/state/year
slice_1_name = "Capacidade Estática e Movimentação Portuária por Município"
slice_1 = db.session.query(Slice).filter_by(slice_name=slice_1_name).first()

params_1 = {
    "datasource": f"{t.id}__table",
    "viz_type": "table",
    # Columns matching the actual Gold model output
    "groupby": ["municipio_nome", "uf", "ano"],
    "metrics": [
        {
            "expressionType": "SIMPLE",
            "column": {"column_name": "total_armazens"},
            "aggregate": "SUM",
            "label": "Total de Armazéns",
        },
        {
            "expressionType": "SIMPLE",
            "column": {"column_name": "total_capacidade_estatica_t"},
            "aggregate": "SUM",
            "label": "Capacidade Estática (t)",
        },
        {
            "expressionType": "SIMPLE",
            "column": {"column_name": "total_atracacoes_portuarias"},
            "aggregate": "SUM",
            "label": "Total Atracações",
        },
        {
            "expressionType": "SIMPLE",
            "column": {"column_name": "tempo_espera_navio_medio_dias"},
            "aggregate": "AVG",
            "label": "Tempo Médio Espera (dias)",
        },
        {
            "expressionType": "SIMPLE",
            "column": {"column_name": "tempo_operacao_navio_medio_dias"},
            "aggregate": "AVG",
            "label": "Tempo Médio Operação (dias)",
        },
    ],
    "row_limit": 1000,
    "show_cell_bars": True,
    "order_desc": True,
}

if not slice_1:
    logger.info(f"Creating chart: {slice_1_name}...")
    slice_1 = Slice(
        slice_name=slice_1_name,
        viz_type="table",
        datasource_type="table",
        datasource_id=t.id,
        params=json.dumps(params_1),
    )
    db.session.add(slice_1)
    db.session.commit()
    logger.info("Chart created.")
else:
    logger.info(f"Chart {slice_1_name} already exists, updating params...")
    slice_1.params = json.dumps(params_1)
    db.session.commit()
    logger.info("Chart params updated.")

# 4. Create Dashboard
dash_slug = "graos-portos"
dash_title = "Logística de Grãos e Portos - CONAB vs ANTAQ"
dash = db.session.query(Dashboard).filter_by(slug=dash_slug).first()

if not dash:
    logger.info(f"Creating dashboard: {dash_title}...")
    dash = Dashboard(
        dashboard_title=dash_title,
        slug=dash_slug,
        slices=[slice_1],
        position_json=json.dumps({
            "GRID_ID": {"children": ["ROW-1"], "id": "GRID_ID", "type": "GRID"},
            "ROOT_ID": {"children": ["GRID_ID"], "id": "ROOT_ID", "type": "ROOT"},
            "ROW-1": {"children": ["CHART-1"], "id": "ROW-1", "meta": {"background": "BACKGROUND_TRANSPARENT"}, "type": "ROW"},
            "CHART-1": {
                "children": [],
                "id": "CHART-1",
                "meta": {"chartId": slice_1.id, "height": 80, "sliceName": slice_1_name, "width": 12},
                "type": "CHART",
            },
        }),
    )
    db.session.add(dash)
    db.session.commit()
    logger.info("Dashboard created successfully!")
else:
    logger.info(f"Dashboard {dash_title} already exists.")
    if slice_1 not in dash.slices:
        dash.slices.append(slice_1)
        db.session.commit()
        logger.info("Linked chart to dashboard.")

# 5. Ferrovia datasets, charts and dashboard (mirrors the pattern above for
#    the two new Gold models built on top of the railway ingestion pipeline).

def get_or_create_dataset(table_name: str, schema: str, database: Database) -> SqlaTable:
    ds = db.session.query(SqlaTable).filter_by(table_name=table_name, schema=schema).first()
    if not ds:
        logger.info(f"Creating dataset for table: {schema}.{table_name}...")
        ds = SqlaTable(table_name=table_name, schema=schema, database_id=database.id)
        db.session.add(ds)
        db.session.commit()
        logger.info("Dataset created.")
    else:
        logger.info(f"Dataset {schema}.{table_name} already exists.")
    try:
        ds.fetch_metadata()
        db.session.commit()
    except Exception as ex:
        logger.warning(f"Could not fetch metadata for {schema}.{table_name}: {ex}")
    return ds


def get_or_create_chart(slice_name: str, viz_type: str, datasource: SqlaTable, params: dict) -> Slice:
    full_params = {"datasource": f"{datasource.id}__table", "viz_type": viz_type, **params}
    sl = db.session.query(Slice).filter_by(slice_name=slice_name).first()
    if not sl:
        logger.info(f"Creating chart: {slice_name}...")
        sl = Slice(
            slice_name=slice_name,
            viz_type=viz_type,
            datasource_type="table",
            datasource_id=datasource.id,
            params=json.dumps(full_params),
        )
        db.session.add(sl)
        db.session.commit()
        logger.info("Chart created.")
    else:
        logger.info(f"Chart {slice_name} already exists, updating params...")
        sl.params = json.dumps(full_params)
        db.session.commit()
        logger.info("Chart params updated.")
    return sl


# Dataset: national annual grain-by-rail overview
ds_graos = get_or_create_dataset("ferrovia_graos_anual", "public_gold", d)

# Dataset: per-railway annual infrastructure & operation profile
ds_infra = get_or_create_dataset("ferrovia_infraestrutura_operacao", "public_gold", d)

# Chart: grain volumes transported by rail, nationally, per year
slice_graos = get_or_create_chart(
    "Grãos Transportados por Ferrovia (Anual - Nacional)",
    "table",
    ds_graos,
    {
        "groupby": ["ano"],
        "metrics": [
            {"expressionType": "SIMPLE", "column": {"column_name": "soja_toneladas"}, "aggregate": "SUM", "label": "Soja (t)"},
            {"expressionType": "SIMPLE", "column": {"column_name": "milho_toneladas"}, "aggregate": "SUM", "label": "Milho (t)"},
            {"expressionType": "SIMPLE", "column": {"column_name": "farelo_soja_toneladas"}, "aggregate": "SUM", "label": "Farelo de Soja (t)"},
            {"expressionType": "SIMPLE", "column": {"column_name": "total_graos_toneladas"}, "aggregate": "SUM", "label": "Total Grãos (t)"},
            {"expressionType": "SIMPLE", "column": {"column_name": "pct_graos_sobre_producao_total"}, "aggregate": "AVG", "label": "% Grãos / Produção Total"},
        ],
        "row_limit": 1000,
        "show_cell_bars": True,
        "order_desc": True,
    },
)

# Chart: per-railway infrastructure & operation profile
slice_infra = get_or_create_chart(
    "Infraestrutura e Operação Ferroviária por Rede",
    "table",
    ds_infra,
    {
        "groupby": ["ferrovia", "ano"],
        "metrics": [
            {"expressionType": "SIMPLE", "column": {"column_name": "pct_tu_ida"}, "aggregate": "AVG", "label": "% TU Ida (rumo ao porto)"},
            {"expressionType": "SIMPLE", "column": {"column_name": "pct_tu_volta"}, "aggregate": "AVG", "label": "% TU Volta"},
            {"expressionType": "SIMPLE", "column": {"column_name": "total_trens_movimentados"}, "aggregate": "SUM", "label": "Trens Movimentados"},
            {"expressionType": "SIMPLE", "column": {"column_name": "total_terminais"}, "aggregate": "SUM", "label": "Total de Terminais"},
            {"expressionType": "SIMPLE", "column": {"column_name": "capacidade_total_tu_dia"}, "aggregate": "SUM", "label": "Capacidade (TU/dia)"},
            {"expressionType": "SIMPLE", "column": {"column_name": "capacidade_total_vagoes_dia"}, "aggregate": "SUM", "label": "Capacidade (Vagões/dia)"},
            {"expressionType": "SIMPLE", "column": {"column_name": "velocidade_media_autorizada_kmh"}, "aggregate": "AVG", "label": "Velocidade Média Autorizada (km/h)"},
        ],
        "row_limit": 1000,
        "show_cell_bars": True,
        "order_desc": True,
    },
)

# Dashboard slug/title are defined here; actual creation/linking happens in
# a single consolidated step at the end of the file (section 7), once every
# chart this dashboard needs has been defined -- see the note there for why.
ferro_slug = "ferrovia-graos"
ferro_title = "Logística Ferroviária de Grãos - ANTT"

# 6. Matriz OD Ferroviária (railway Origin-Destination matrix for grain
#    cargo). Added 2026-07-20. Dataset columns: ano, mercadoria, uf_origem,
#    regiao_origem, estacao_origem, sigla_estacao_origem, uf_destino,
#    regiao_destino, estacao_destino, sigla_estacao_destino,
#    qtd_movimentacoes, toneladas_uteis, toneladas_km_uteis.
ds_matriz_od = get_or_create_dataset("ferrovia_matriz_od", "public_gold", d)

# Chart: detailed OD table -- the matrix itself, sortable/filterable in the
# dashboard (origin, destination, product, year, volume).
slice_matriz_od_tabela = get_or_create_chart(
    "Matriz OD Ferroviária de Grãos - Detalhe",
    "table",
    ds_matriz_od,
    {
        "groupby": ["ano", "mercadoria", "uf_origem", "estacao_destino", "uf_destino"],
        "metrics": [
            {"expressionType": "SIMPLE", "column": {"column_name": "toneladas_uteis"}, "aggregate": "SUM", "label": "Toneladas Úteis"},
            {"expressionType": "SIMPLE", "column": {"column_name": "toneladas_km_uteis"}, "aggregate": "SUM", "label": "Toneladas x Km Úteis"},
            {"expressionType": "SIMPLE", "column": {"column_name": "qtd_movimentacoes"}, "aggregate": "SUM", "label": "Qtd. Movimentações"},
        ],
        "row_limit": 1000,
        "show_cell_bars": True,
        "order_desc": True,
    },
)

# Chart: Sankey diagram -- UF de origem -> estação/porto de destino, the
# classic OD-matrix visualization. Aggregated across all years/products so
# the flow is legible; users can still read exact values from the table
# chart above.
#
# NOTE 2026-07-22: this MUST use viz_type "sankey_v2" with separate
# source/target fields, not the legacy "sankey" viz_type with a combined
# "groupby" list. The legacy schema is silently unrunnable in this Superset
# version (empty Source/Target controls -> "Data error") but get_or_create_chart
# always overwrites params on every container restart, so a stale/legacy
# definition here reintroduces the bug on every `docker compose up` even
# after manually fixing it in the UI. Keep this in sync with whatever is
# manually verified working in Explore.
slice_matriz_od_sankey = get_or_create_chart(
    "Matriz OD Ferroviária de Grãos - Fluxo (UF Origem -> Porto Destino)",
    "sankey_v2",
    ds_matriz_od,
    {
        "source": "uf_origem",
        "target": "estacao_destino",
        "metric": {"expressionType": "SIMPLE", "column": {"column_name": "toneladas_uteis"}, "aggregate": "SUM", "label": "Toneladas Úteis"},
        "row_limit": 50,
    },
)

# Chart: top origin-destination routes by tonnage (all years). NOTE
# 2026-07-22: there used to be a broken duplicate of this chart created here
# under the same-ish name "Matriz OD Ferroviária de Grãos - Top Rotas" using
# the legacy "dist_bar" viz_type, which is fully deprecated/unsupported in
# this Superset version ("This visualization type is not supported"). It has
# been replaced by this correct definition (matching what was built by hand
# in the Explore UI), using "echarts_timeseries_bar" -- so this script can
# now reproduce it on a brand-new machine instead of requiring someone to
# rebuild it manually.
slice_matriz_od_top_rotas = get_or_create_chart(
    "Matriz OD Ferroviária de Grãos - Top Rotas (Toneladas)",
    "echarts_timeseries_bar",
    ds_matriz_od,
    {
        "x_axis": "estacao_destino",
        "groupby": ["uf_origem"],
        "metrics": [
            {"expressionType": "SIMPLE", "column": {"column_name": "toneladas_uteis"}, "aggregate": "SUM", "label": "SUM(toneladas_uteis)"},
        ],
        "row_limit": "30",
        "order_desc": True,
    },
)

# Chart: pivot table, ano x mercadoria.
slice_pivot_ano_table = get_or_create_chart(
    "Matriz OD Ferroviária de Grãos - Pivot Table (Ano x Mercadoria)",
    "pivot_table_v2",
    ds_matriz_od,
    {
        "groupbyRows": ["ano"],
        "groupbyColumns": ["mercadoria"],
        "metrics": [
            {"expressionType": "SIMPLE", "column": {"column_name": "toneladas_uteis"}, "aggregate": "SUM", "label": "SUM(toneladas_uteis)"},
        ],
        "row_limit": 10000,
        "aggregateFunction": "Sum",
        "order_desc": True,
        "colTotals": True,
        "rowTotals": True,
        "transposePivot": False,
        "combineMetric": False,
    },
)

# Chart: stacked-bar equivalent of the pivot above (ano x mercadoria).
slice_pivot_ano_chart = get_or_create_chart(
    "Matriz OD Ferroviária de Grãos - Pivot Chart (Ano x Mercadoria)",
    "echarts_timeseries_bar",
    ds_matriz_od,
    {
        "x_axis": "ano",
        "groupby": ["mercadoria"],
        "metrics": [
            {"expressionType": "SIMPLE", "column": {"column_name": "toneladas_uteis"}, "aggregate": "SUM", "label": "SUM(toneladas_uteis)"},
        ],
        "row_limit": 10000,
        "order_desc": True,
    },
)

# Chart: detailed pivot table, UF origem x ano x estação destino (rows) x
# mercadoria (columns).
slice_pivot_det_table = get_or_create_chart(
    "Matriz OD Ferroviária de Grãos - Pivot Table Detalhada (UF Origem x Ano x Estação Destino x Mercadoria)",
    "pivot_table_v2",
    ds_matriz_od,
    {
        "groupbyRows": ["uf_origem", "ano", "estacao_destino"],
        "groupbyColumns": ["mercadoria"],
        "metrics": [
            {"expressionType": "SIMPLE", "column": {"column_name": "toneladas_uteis"}, "aggregate": "SUM", "label": "SUM(toneladas_uteis)"},
        ],
        "row_limit": 10000,
        "aggregateFunction": "Sum",
        "order_desc": True,
        "colTotals": True,
        "rowTotals": True,
    },
)

# Chart: stacked-bar equivalent of the detailed pivot above (UF Origem ->
# Estação Destino -> Mercadoria). Replaced an earlier Sunburst version per
# user request on 2026-07-21 -- keep this as the stacked-bar pattern.
slice_pivot_det_chart = get_or_create_chart(
    "Matriz OD Ferroviária de Grãos - Pivot Chart (UF Origem → Estação Destino → Mercadoria)",
    "echarts_timeseries_bar",
    ds_matriz_od,
    {
        "x_axis": "uf_origem",
        "groupby": ["mercadoria", "estacao_destino"],
        "metrics": [
            {"expressionType": "SIMPLE", "column": {"column_name": "toneladas_uteis"}, "aggregate": "SUM", "label": "SUM(toneladas_uteis)"},
        ],
        "row_limit": 10000,
        "order_desc": True,
    },
)

# 7. Create/link the railway dashboard. IMPORTANT: this is deliberately done
# ONCE, here, after every chart the dashboard needs has been defined above --
# not incrementally next to each chart -- for two reasons:
#   1. On a brand-new machine (fresh DB, no prior dashboard), this must be
#      able to create the dashboard with the FULL chart set and FULL layout
#      in one shot; splitting this across multiple "if not ferro_dash"
#      blocks earlier in the file meant only the first couple of charts
#      that existed at that point in the script ever made it into
#      position_json, and the rest were merely linked (present in the
#      dashboard's chart list) but invisible (missing from the actual
#      layout) on a fresh install.
#   2. On a machine where the dashboard already exists (e.g. every restart
#      of a long-running dev environment), this script must NEVER overwrite
#      position_json -- the layout may have been hand-tuned in the Superset
#      UI (row/column placement, chart order, etc.), and this script reruns
#      on every container start (see docker-compose.yml), so touching
#      position_json here would silently wipe out manual layout changes
#      every time the stack restarts. In that case we only ensure every
#      chart is *linked* to the dashboard (so it will appear in "Edit
#      dashboard > add chart" if it's missing from the layout), never touch
#      the layout itself.
all_ferro_slices = [
    slice_graos,
    slice_infra,
    slice_matriz_od_sankey,
    slice_matriz_od_top_rotas,
    slice_matriz_od_tabela,
    slice_pivot_ano_table,
    slice_pivot_ano_chart,
    slice_pivot_det_table,
    slice_pivot_det_chart,
]

ferro_dash = db.session.query(Dashboard).filter_by(slug=ferro_slug).first()

if not ferro_dash:
    logger.info(f"Creating dashboard: {ferro_title}...")

    def _chart_meta(slice_obj, width):
        return {
            "children": [],
            "id": f"CHART-{slice_obj.id}",
            "meta": {"chartId": slice_obj.id, "height": 80, "sliceName": slice_obj.slice_name, "width": width},
            "type": "CHART",
        }

    position = {
        "GRID_ID": {"children": ["ROW-1", "ROW-2", "ROW-3", "ROW-4", "ROW-5", "ROW-6"], "id": "GRID_ID", "type": "GRID"},
        "ROOT_ID": {"children": ["GRID_ID"], "id": "ROOT_ID", "type": "ROOT"},
        "ROW-1": {"children": [f"CHART-{slice_graos.id}"], "id": "ROW-1", "meta": {"background": "BACKGROUND_TRANSPARENT"}, "type": "ROW"},
        "ROW-2": {"children": [f"CHART-{slice_infra.id}"], "id": "ROW-2", "meta": {"background": "BACKGROUND_TRANSPARENT"}, "type": "ROW"},
        "ROW-3": {"children": [f"CHART-{slice_matriz_od_sankey.id}", f"CHART-{slice_matriz_od_top_rotas.id}"], "id": "ROW-3", "meta": {"background": "BACKGROUND_TRANSPARENT"}, "type": "ROW"},
        "ROW-4": {"children": [f"CHART-{slice_matriz_od_tabela.id}"], "id": "ROW-4", "meta": {"background": "BACKGROUND_TRANSPARENT"}, "type": "ROW"},
        "ROW-5": {"children": [f"CHART-{slice_pivot_ano_table.id}", f"CHART-{slice_pivot_ano_chart.id}"], "id": "ROW-5", "meta": {"background": "BACKGROUND_TRANSPARENT"}, "type": "ROW"},
        "ROW-6": {"children": [f"CHART-{slice_pivot_det_table.id}", f"CHART-{slice_pivot_det_chart.id}"], "id": "ROW-6", "meta": {"background": "BACKGROUND_TRANSPARENT"}, "type": "ROW"},
        f"CHART-{slice_graos.id}": _chart_meta(slice_graos, 12),
        f"CHART-{slice_infra.id}": _chart_meta(slice_infra, 12),
        f"CHART-{slice_matriz_od_sankey.id}": _chart_meta(slice_matriz_od_sankey, 6),
        f"CHART-{slice_matriz_od_top_rotas.id}": _chart_meta(slice_matriz_od_top_rotas, 6),
        f"CHART-{slice_matriz_od_tabela.id}": _chart_meta(slice_matriz_od_tabela, 12),
        f"CHART-{slice_pivot_ano_table.id}": _chart_meta(slice_pivot_ano_table, 6),
        f"CHART-{slice_pivot_ano_chart.id}": _chart_meta(slice_pivot_ano_chart, 6),
        f"CHART-{slice_pivot_det_table.id}": _chart_meta(slice_pivot_det_table, 6),
        f"CHART-{slice_pivot_det_chart.id}": _chart_meta(slice_pivot_det_chart, 6),
    }

    ferro_dash = Dashboard(
        dashboard_title=ferro_title,
        slug=ferro_slug,
        slices=all_ferro_slices,
        position_json=json.dumps(position),
    )
    db.session.add(ferro_dash)
    db.session.commit()
    logger.info("Dashboard created successfully with full chart set and layout!")
else:
    logger.info(f"Dashboard {ferro_title} already exists.")
    changed = False
    for sl in all_ferro_slices:
        if sl not in ferro_dash.slices:
            ferro_dash.slices.append(sl)
            changed = True
    if changed:
        db.session.commit()
        logger.info("Linked missing charts to dashboard (layout untouched).")

logger.info("Initialization script complete!")
