
# CONNEXA Monitor — Tablero de Control (Streamlit)

Aplicación Python (Streamlit) para monitorear el uso de la plataforma **CONNEXA**, con menús y paneles para KPIs.
Incluye el primer indicador (*OC generadas desde CONNEXA*) y stubs para extender al resto.

## Características
- Dashboard dinámico con filtros (rango de fechas, comprador, proveedor).
- KPIs clave:
  1) **Generación de OC desde CONNEXA** (implementado).
  2) **Aprobación de OC en SGM** (stub — requiere SQL Server y tablas SGM).
  3) **Proporción OC CONNEXA vs total SGM** (stub con lógica de mapeo sugerida).
  4) **Proveedores reabastecidos con Comprador Inteligente** (stub).
  5) **Ranking de Compradores que más usan el sistema** (implementado usando fuente CONNEXA).
- Arquitectura modular: `modules/db.py`, `modules/queries.py`, `modules/ui.py`.
- Cache de consultas con TTL para alivianar la BD.
- Timezone: *America/Argentina/Buenos_Aires*.

## Requisitos
- Python 3.10+
- PostgreSQL accesible (credenciales en `.env`).
- (Opcional) SQL Server para métricas SGM (credenciales en `.env`).

## Instalación
```bash
python -m venv .venv
. .venv/bin/activate  # Windows: .venv\Scripts\activate
pip install -r requirements.txt
cp .env.example .env
# Editar .env con credenciales reales (PG_* y si corresponde SQLSERVER_*)
```

## Ejecución
```bash
streamlit run app.py
```

## Estructura
```
connexa_monitor/
  app.py
  requirements.txt
  .env.example
  modules/
    db.py
    queries.py
    ui.py
  pages/
    01_Indicador_1_OC_Generadas.py
    02_Indicador_2_OC_Aprobadas_SGM.py
    03_Indicador_3_Proporcion_CI_vs_SGM.py
    04_Indicador_4_Proveedores_CI.py
    05_Indicador_5_Ranking_Compradores.py
```

## Notas de Datos
- Fuente CONNEXA: `public.t080_oc_precarga_kikker`.
- Se sugiere crear `mon` (schema) para vistas auxiliares (ver `queries.py`).
- SGM: definir origen/tablas reales (placeholders en `queries.py`).

## Licencia
Uso interno.

## Transferencias legacy SGM / VKM desde Base 2

La página **23 · Transferencias SGM VKM Base 2** consulta las líneas cargadas en
SGM desde la sucursal 41 hacia destinos clasificados como Mayoristas (`M`) o
Pueblo (`P`) en `src.t100_empresa_suc`. Permite consultar un período de solicitud
y filtrar por comprador, proveedor, destino, estado VKM,
usuario solicitante **`INIUsuReg`**, artículo, descripción o identificador.

Fuentes de solo lectura:

- `data-sync.dbo.T058_ARTICULOS_TRANSF_PEND`: solicitudes SGM, incluyendo cargas manuales.
- `VALKIMIA.dbo.IntNecIN`, mediante el servidor vinculado de data-sync: estados y
  cantidades VKM, enlazados por `INIIdSincro = U_ID_SINCRO`, artículo, origen y destino.
  Incluye necesidades con `INIIdSincro > 0` que ya no tengan fila actual en T058,
  necesarias para consultar PRE, REM y ETR históricos. Se conserva la fuente de
  cada cantidad; sin fila SGM, los bultos se calculan desde `INICnt1 / INIUxB`.
  La fecha de solicitud es el alta SGM o, si ya no existe, `INIFecReg` de VKM.
  Se usa la fuente de `repl.V_VALKIMIA_ESTADO_TRANFERENCIAS` porque esa vista tiene
  un corte fijo `INIFecEnt > '2026-03-01'`.
- `diarco_data.src.base_stock_sucursal`: stock informado de la 41 y su fecha.
  La comparación se hace en unidades o kg; los bultos equivalentes usan el
  factor de la transferencia SGM o el factor VKM si no existe fila SGM.
  El stock no se suma entre destinos.

Se conservan ACO, PRE, ENV, REM y ETR y se muestran otros estados que aparezcan.
Las canceladas ETR no consumen pendiente aunque VKM informe una cantidad preparada.
Un envío SGM sin necesidad VKM queda con saldo sin confirmar. Las necesidades
VKM múltiples se agrupan por línea SGM sin multiplicar los bultos solicitados.
El saldo mostrado compara exclusivamente las transferencias seleccionadas con
la foto de stock; no asigna ni reserva stock. La consulta histórica no reconstruye
solicitudes eliminadas de ambas fuentes ni las que VKM no vincula con un ID SGM.

**Preparar Excel** genera un archivo con resumen por artículo y detalle. Cada
hoja incluye los filtros realmente aplicados, período, origen y fecha de lectura;
los encabezados quedan congelados y la tabla permite autofiltros. Se requieren
las conexiones `SQL_*` a data-sync y `DIARCO_PG_*` (o `PG_*`) a diarco_data, y el
controlador ODBC indicado en `SQL_DRIVER` instalado en el equipo.
