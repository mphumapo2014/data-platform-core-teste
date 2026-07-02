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

logger.info("Initialization script complete!")
