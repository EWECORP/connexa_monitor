from datetime import date, datetime
from io import BytesIO

import pandas as pd
import pytest
from openpyxl import load_workbook

from modules.queries.transferencias_sgm import (
    construir_reporte, consulta_sgm, filtrar_reporte, resumen_articulos,
)
from modules.transferencias_excel import generar_excel_transferencias


def fuentes():
    sgm = pd.DataFrame([
        dict(id_sgm=i, articulo=10, sucursal_origen=41, sucursal_destino=dest,
             fecha_sgm=datetime(2026, 12, 7), usuario_sgm="OTRO_USUARIO ",
             enviado_sgm=enviado, bultos_sgm=10., factor_sgm=6.)
        for i, dest, enviado in [(1, 1, "S"), (2, 2, "S"), (3, 1, "N"), (4, 2, "S")]
    ])
    vkm = pd.DataFrame([
        dict(id_vkm=100 + i, id_sgm=i, articulo=10, sucursal_origen=41, sucursal_destino=dest,
             estado_vkm=estado, usuario_solicitante="  comprador1 ",
             fecha_vkm=datetime(2026, 12, 7), fecha_estado_vkm=datetime(2026, 12, 7),
             fecha_entrega=datetime(2026, 12, 8), cantidad_vkm=60.,
             preparado_vkm=preparado, remitido_vkm=remitido, factor_vkm=6.)
        for i, dest, estado, preparado, remitido in [(1, 1, "ACO", 0., 0.), (2, 2, "ETR", 60., 0.)]
    ])
    articulos = pd.DataFrame([dict(articulo=10, descripcion="ARTÍCULO", codigo_proveedor=20,
        proveedor="PROVEEDOR", codigo_comprador=30, comprador="COMPRADOR", medida="unidades",
        stock_base2=100., factor_stock=6., transfer_pendiente_stock=-20.,
        fecha_stock=datetime(2026, 12, 6), fecha_actualizacion_stock=datetime(2026, 12, 7))])
    sucursales = pd.DataFrame([dict(sucursal_destino=1, sucursal="Sucursal M", tipo_sucursal="M"),
                              dict(sucursal_destino=2, sucursal="Sucursal P", tipo_sucursal="P")])
    return sgm, vkm, articulos, sucursales


def test_cancelacion_con_marca_de_preparado_no_consume_pendiente():
    df = construir_reporte(*fuentes()).set_index("id_sgm")
    assert df.loc[2, "preparado_vkm"] == 60
    assert df.loc[2, "pendiente"] == 0
    assert df.loc[1, "pendiente"] == 60
    assert df.loc[3, "pendiente"] == 60
    assert pd.isna(df.loc[4, "pendiente"])
    assert df.loc[1, "stock_bultos"] == pytest.approx(100 / 6)


def test_resumen_no_suma_stock_entre_destinos_ni_oculta_saldo_desconocido():
    df = construir_reporte(*fuentes())
    resumen = resumen_articulos(df).iloc[0]
    assert resumen.stock_base2 == 100
    assert resumen.bultos_solicitados == 40
    assert pd.isna(resumen.pendiente)
    assert resumen.lineas_sin_saldo == 1
    assert resumen_articulos(df[df.id_sgm != 4]).iloc[0].saldo_vs_pendiente == -20


def test_usuario_solicitante_se_filtra_por_ini_usureg_y_no_por_sgm():
    df = construir_reporte(*fuentes())
    assert filtrar_reporte(df, usuarios=("comprador1",)).id_sgm.tolist() == [1, 2]
    assert filtrar_reporte(df, usuarios=("OTRO_USUARIO",)).empty
    assert filtrar_reporte(df, usuarios=("SIN_VKM",)).id_sgm.tolist() == [3, 4]
    assert filtrar_reporte(df, estados=("ETR",), destinos=(2,)).id_sgm.tolist() == [2]
    assert filtrar_reporte(df, compradores=(30,), proveedores=(999,)).empty


def test_necesidades_multiples_no_duplican_sgm_y_se_conservan_estados():
    sgm, vkm, articulos, sucursales = fuentes()
    extra = vkm.iloc[[0]].assign(id_vkm=999, estado_vkm="PRE", cantidad_vkm=12., remitido_vkm=2.)
    df = construir_reporte(sgm, pd.concat([vkm, extra, extra]), articulos, sucursales)
    fila = df[df.id_sgm == 1].iloc[0]
    assert len(df) == len(sgm)
    assert fila.registros_vkm == 2
    assert fila.estados == ("ACO", "PRE")
    assert fila.pendiente == 70
    assert fila.bultos_sgm == 10
    assert filtrar_reporte(df, estados=("PRE",)).id_sgm.tolist() == [1]


@pytest.mark.parametrize("estado,remitido,pendiente", [("PRE", 10, 50), ("ENV", 0, 0), ("REM", 60, 0), ("RARO", 0, None)])
def test_estados_y_saldos(estado, remitido, pendiente):
    sgm, vkm, articulos, sucursales = fuentes()
    vkm.loc[0, ["estado_vkm", "remitido_vkm"]] = [estado, remitido]
    fila = construir_reporte(sgm, vkm, articulos, sucursales).iloc[0]
    if pendiente is None:
        assert pd.isna(fila.pendiente)
    else:
        assert fila.pendiente == pendiente


def test_clave_completa_evitar_cruce_de_otro_articulo():
    sgm, vkm, articulos, sucursales = fuentes()
    vkm.loc[0, "articulo"] = 999
    fila = construir_reporte(sgm, vkm, articulos, sucursales).iloc[0]
    assert fila.estado_vkm == "SIN_VKM"
    assert pd.isna(fila.pendiente)


def test_vkm_conserva_pre_env_y_canceladas_que_ya_no_estan_en_sgm():
    sgm, vkm, articulos, sucursales = fuentes()
    huerfana = vkm.iloc[[0]].assign(id_vkm=888, id_sgm=888, estado_vkm="PRE")
    df = construir_reporte(sgm.iloc[:0], pd.concat([vkm, huerfana]), articulos, sucursales)
    assert len(df) == 3
    assert set(df.estado_vkm) == {"ACO", "PRE", "ETR"}
    assert df.fuente.eq("VKM (sin fila actual en SGM)").all()
    assert df.bultos_sgm.isna().all()
    assert df.bultos_solicitados.eq(10).all()
    assert df.fecha_solicitud.notna().all()
    assert filtrar_reporte(df, estados=("ETR",)).iloc[0].pendiente == 0


def test_fuentes_sin_vkm_y_stock_faltante():
    sgm, vkm, articulos, sucursales = fuentes()
    articulos["stock_base2"] = None
    df = construir_reporte(sgm, vkm.iloc[:0], articulos, sucursales)
    assert df.estado_vkm.eq("SIN_VKM").all()
    assert df.cobertura_linea.eq("Sin dato de stock").all()
    with pytest.raises(ValueError, match="stock"):
        construir_reporte(sgm, vkm, pd.concat([articulos, articulos]), sucursales)


def test_sin_factor_no_se_inventan_bultos_ni_se_pierden_unidades_vkm():
    sgm, vkm, articulos, sucursales = fuentes()
    vkm["factor_vkm"] = 0.
    df = construir_reporte(sgm.iloc[:0], vkm, articulos, sucursales)
    assert df.bultos_solicitados.isna().all()
    assert df.stock_bultos.isna().all()
    assert df.iloc[0].pendiente == 60
    assert pd.isna(resumen_articulos(df).iloc[0].bultos_solicitados)


def test_periodo_sgm_incluye_todo_el_ultimo_dia_y_todas_las_fechas():
    _, params = consulta_sgm((1, 2), date(2026, 12, 1), date(2026, 12, 7))
    assert params["fin"] == date(2026, 12, 8)
    sql, params = consulta_sgm((1, 2), None, None)
    assert "p.F_ALTA >=" not in str(sql)
    assert params == {"sucursales": (1, 2)}
    with pytest.raises(ValueError):
        consulta_sgm((), None, None)


def test_excel_filtros_encabezados_fechas_y_textos_seguros():
    df = construir_reporte(*fuentes())
    df.loc[0, "descripcion"] = "=HYPERLINK(\"prueba\")"
    filtros = {"Origen": "Base 2 · Sucursal 41", "Usuario solicitante (INIUsuReg)": "COMPRADOR1",
               "Período": "01/12/2026 al 07/12/2026", "Estado": "ACO, ETR"}
    datos = generar_excel_transferencias(df, resumen_articulos(df), filtros, datetime(2026, 12, 7, 15, 30))
    wb = load_workbook(BytesIO(datos))
    assert wb.sheetnames == ["Resumen por artículo", "Detalle transferencias"]
    for hoja in wb:
        valores = {fila[0].value: fila[1].value for fila in hoja if len(fila) > 1}
        for nombre, valor in filtros.items():
            assert valores[nombre] == valor
        encabezado = int(hoja.freeze_panes[1:]) - 1
        assert hoja.cell(encabezado, 1).value in ("Artículo", "ID SGM")
        assert hoja.auto_filter.ref.startswith(f"A{encabezado}:")
        assert hoja.max_row == encabezado + (len(df) if hoja.title.startswith("Detalle") else 1)
    hoja = wb["Detalle transferencias"]
    celdas = [c for fila in hoja for c in fila if c.value == '=HYPERLINK("prueba")']
    assert len(celdas) == 1 and celdas[0].data_type == "s"
