"""Consulta para compradores de transferencias legacy cargadas en SGM."""

from datetime import datetime, timedelta
import os
from zoneinfo import ZoneInfo

import pandas as pd
import streamlit as st

from modules.db import get_diarco_engine, get_sqlserver_engine
from modules.queries.transferencias_sgm import (
    ESTADOS, cargar_transferencias, filtrar_reporte, resumen_articulos,
)
from modules.transferencias_excel import (
    COLUMNAS_DETALLE, COLUMNAS_RESUMEN, NOTA_STOCK,
    columnas_reporte, generar_excel_transferencias,
)
from modules.ui import render_header


st.set_page_config(page_title="Transferencias SGM / VKM · Base 2", page_icon="🚚", layout="wide")
render_header("Transferencias SGM / VKM · Base 2 (41)")
st.caption(
    "Consulte las transferencias cargadas en SGM desde Base 2 hacia sucursales "
    "Mayoristas y Pueblo, su estado en Valkimia y el stock informado de la 41."
)
TTL = int(os.getenv("CACHE_TTL_SECONDS", "300"))
ZONA = ZoneInfo("America/Argentina/Buenos_Aires")


@st.cache_data(ttl=TTL, max_entries=10, show_spinner=False)
def cargar(desde, hasta):
    sql = get_sqlserver_engine()
    if sql is None:
        raise RuntimeError("Configure la conexión SQL_SERVER / SQL_DATABASE de data-sync.")
    return cargar_transferencias(sql, get_diarco_engine(), desde, hasta), datetime.now(ZONA)


def opciones(df, codigo, nombre):
    datos = df[[codigo, nombre]].dropna(subset=[codigo]).drop_duplicates(codigo)
    return {
        int(fila[0]): f"{int(fila[0])} · {fila[1] if pd.notna(fila[1]) else 'Sin nombre'}"
        for fila in datos.sort_values(codigo).itertuples(index=False, name=None)
    }


with st.form("consulta_transferencias_sgm"):
    c1, c2 = st.columns(2)
    hoy = datetime.now(ZONA).date()
    desde = c1.date_input("Fecha solicitud desde", value=hoy - timedelta(days=30))
    hasta = c2.date_input("Fecha solicitud hasta (inclusive)", value=hoy)
    st.caption("Se usa el alta SGM si la fila aún existe; en caso contrario, el registro VKM (INIFecReg).")
    consultar = st.form_submit_button("Consultar / actualizar transferencias", type="primary")

if consultar:
    if desde > hasta:
        st.error("La fecha inicial debe ser anterior o igual a la final.")
    else:
        try:
            cargar.clear()
            with st.spinner("Consultando SGM, Valkimia y stock de Base 2…"):
                datos, consultado = cargar(desde, hasta)
            st.session_state["legacy_transferencias"] = (datos, consultado, desde, hasta)
            # Una nueva consulta vuelve a todos los filtros para no conservar opciones vencidas.
            for clave in ("lt_compradores", "lt_proveedores", "lt_destinos", "lt_usuarios", "lt_estados", "lt_buscar"):
                st.session_state.pop(clave, None)
        except Exception:
            st.session_state.pop("legacy_transferencias", None)
            st.error(
                "No fue posible consultar las fuentes. Verifique la conexión de data-sync, "
                "el controlador ODBC configurado y el acceso a SGM/VKM y diarco_data."
            )

if "legacy_transferencias" not in st.session_state:
    st.info("Seleccione el período y presione Consultar / actualizar transferencias.")
    st.stop()

datos, consultado, aplicado_desde, aplicado_hasta = st.session_state["legacy_transferencias"]
periodo = f"{aplicado_desde:%d/%m/%Y} al {aplicado_hasta:%d/%m/%Y}"
st.caption(f"Período consultado (solicitud): {periodo} · Lectura: {consultado:%d/%m/%Y %H:%M:%S} Buenos Aires")
if datos.empty:
    st.info("No hay transferencias de Base 2 hacia sucursales Mayoristas o Pueblo en el período consultado.")
    st.stop()

compradores = opciones(datos, "codigo_comprador", "comprador")
proveedores = opciones(datos, "codigo_proveedor", "proveedor")
destinos = opciones(datos, "sucursal_destino", "sucursal")
usuarios = sorted({usuario for lista in datos.usuarios_solicitantes for usuario in lista})
estados = sorted({estado for lista in datos.estados for estado in lista})
with st.container(border=True):
    c1, c2, c3 = st.columns(3)
    compradores_sel = c1.multiselect("Comprador", list(compradores), format_func=compradores.get, key="lt_compradores")
    proveedores_sel = c2.multiselect("Proveedor", list(proveedores), format_func=proveedores.get, key="lt_proveedores")
    destinos_sel = c3.multiselect("Sucursal destino", list(destinos), format_func=destinos.get, key="lt_destinos")
    c1, c2, c3 = st.columns(3)
    usuarios_sel = c1.multiselect("Usuario solicitante (INIUsuReg)", usuarios, key="lt_usuarios")
    estados_sel = c2.multiselect("Estado VKM", estados, format_func=lambda e: f"{e} · {ESTADOS.get(e, 'Otro estado')}", key="lt_estados")
    buscar = c3.text_input("Buscar artículo, descripción o ID SGM/VKM", key="lt_buscar")
    st.caption("Sin selección se incluyen todos los valores. SIN_VKM indica que no se encontró una necesidad con la misma clave SGM, artículo, origen y destino.")

detalle = filtrar_reporte(datos, compradores_sel, proveedores_sel, destinos_sel, usuarios_sel, estados_sel, buscar)
if detalle.empty:
    st.info("No hay transferencias que coincidan con estos filtros.")
    st.stop()
resumen = resumen_articulos(detalle)

c1, c2, c3 = st.columns(3)
c1.metric("Transferencias", f"{len(detalle):,}")
c2.metric("Artículos", f"{detalle.articulo.nunique():,}")
bultos = detalle.bultos_solicitados.sum(min_count=len(detalle))
c3.metric("Bultos solicitados", "Sin dato completo" if pd.isna(bultos) else f"{bultos:,.2f}")
columnas = st.columns(6)
for columna, estado in zip(columnas, ESTADOS):
    cantidad = detalle.estados.map(lambda valores: estado in valores).sum()
    columna.metric(f"{estado} · {ESTADOS[estado]}", f"{cantidad:,}")

st.caption(NOTA_STOCK)
if detalle.registros_vkm.gt(1).any():
    st.info("Algunas líneas SGM tienen múltiples necesidades VKM: se muestran sus estados y cantidades agrupados, sin duplicar los bultos SGM.")
if detalle.pendiente.isna().any():
    st.info("Hay saldos sin confirmar. Un envío marcado en SGM sin registro VKM, o un estado desconocido, requiere conciliación y no se cuenta como pendiente cero.")

tab_detalle, tab_resumen = st.tabs(["Detalle de transferencias", "Stock Base 2 por artículo"])
with tab_detalle:
    principales = [
        "id_sgm", "fecha_solicitud", "usuario_solicitante", "sucursal_destino", "sucursal",
        "articulo", "descripcion", "estado_vkm", "bultos_solicitados", "pendiente", "medida",
        "stock_base2", "stock_bultos", "cobertura_linea", "fecha_stock", "control",
    ]
    st.dataframe(columnas_reporte(detalle, {c: COLUMNAS_DETALLE[c] for c in principales}), hide_index=True, width="stretch")
    with st.expander("Ver trazabilidad y cantidades completas SGM / VKM"):
        st.dataframe(columnas_reporte(detalle, COLUMNAS_DETALLE), hide_index=True, width="stretch")
with tab_resumen:
    st.caption("El stock se muestra una sola vez por artículo. El saldo compara el stock informado con el pendiente de los filtros seleccionados.")
    st.dataframe(columnas_reporte(resumen, COLUMNAS_RESUMEN), hide_index=True, width="stretch")

filtros = {
    "Origen": "Base 2 · Sucursal 41",
    "Destinos habilitados": "Mayoristas (M) y Pueblo (P)",
    "Período (fecha solicitud)": periodo,
    "Criterio de fecha": "Alta SGM; si ya no existe la fila SGM, registro VKM (INIFecReg)",
    "Comprador": ", ".join(compradores[v] for v in compradores_sel) or "Todos",
    "Proveedor": ", ".join(proveedores[v] for v in proveedores_sel) or "Todos",
    "Sucursal destino": ", ".join(destinos[v] for v in destinos_sel) or "Todas",
    "Usuario solicitante (INIUsuReg)": ", ".join(usuarios_sel) or "Todos",
    "Estado VKM": ", ".join(estados_sel) or "Todos",
    "Búsqueda": buscar.strip() or "Sin filtro",
    "Lectura de fuentes (Buenos Aires)": consultado.strftime("%d/%m/%Y %H:%M:%S"),
}
with st.expander("Criterios de lectura"):
    st.markdown(
        "- **ACO:** registrada en VKM. **PRE:** en preparación. **ENV:** enviada. "
        "**REM:** remitida. **ETR:** cancelada.\n"
        "- Pendiente VKM: solicitado menos remitido, con piso cero, solo para ACO/PRE. "
        "ETR, ENV y REM tienen pendiente cero. El preparado se conserva tal como lo informa VKM.\n"
        "- Sin registro VKM y con marca SGM N: se considera pendiente la cantidad SGM. "
        "Con otra marca, el saldo queda sin confirmar.\n"
        "- Stock: valor informado en la sucursal 41, en unidades o kg según el artículo. "
        "Bultos equivalentes: stock dividido por el factor SGM o, si no existe, INIUxB de VKM.\n"
        "- Comprador y proveedor corresponden al maestro actual del artículo. "
        "El filtro de usuario utiliza INIUsuReg, independiente del usuario SGM.\n"
        "- Se incluyen las necesidades de VKM aunque ya no tengan fila en T058. "
        "En esos casos, la cantidad solicitada y los bultos provienen de VKM y se indica la fuente. "
        "La correlación histórica requiere un INIIdSincro positivo."
    )

if st.button("Preparar Excel", type="primary"):
    with st.spinner("Generando Excel con los filtros aplicados…"):
        archivo = generar_excel_transferencias(detalle, resumen, filtros)
    st.download_button(
        "Descargar Excel", data=archivo,
        file_name=f"transferencias_sgm_vkm_base2_{datetime.now(ZONA):%Y%m%d_%H%M%S}.xlsx",
        mime="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        on_click="ignore",
    )
