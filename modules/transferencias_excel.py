"""Exportación del reporte legacy con sus filtros en cada hoja."""

from __future__ import annotations

from datetime import datetime
from io import BytesIO
from zoneinfo import ZoneInfo

import pandas as pd
from openpyxl import Workbook
from openpyxl.cell.cell import ILLEGAL_CHARACTERS_RE
from openpyxl.styles import Alignment, Font, PatternFill
from openpyxl.utils import get_column_letter


COLUMNAS_DETALLE = {
    "id_sgm": "ID SGM", "fecha_solicitud": "Fecha solicitud", "fuente": "Fuente de la solicitud",
    "fecha_sgm": "Fecha alta SGM",
    "usuario_sgm": "Usuario SGM", "usuario_solicitante": "Usuario solicitante INIUsuReg",
    "sucursal_origen": "Sucursal origen", "sucursal_destino": "Sucursal destino",
    "sucursal": "Destino", "tipo_sucursal": "Tipo sucursal",
    "codigo_comprador": "Código comprador", "comprador": "Comprador",
    "codigo_proveedor": "Código proveedor", "proveedor": "Proveedor",
    "articulo": "Artículo", "descripcion": "Descripción", "medida": "Unidad de medida",
    "bultos_sgm": "Bultos SGM", "factor_sgm": "Factor SGM",
    "bultos_solicitados": "Bultos solicitados (SGM o VKM)",
    "cantidad_sgm": "Cantidad SGM (unidades/kg)",
    "id_vkm": "ID VKM", "registros_vkm": "Necesidades VKM",
    "estado_vkm": "Estado VKM", "enviado_sgm": "Marca envío SGM",
    "fecha_vkm": "Fecha registro VKM", "fecha_estado_vkm": "Fecha estado VKM",
    "fecha_entrega": "Fecha entrega VKM",
    "cantidad_vkm": "Solicitado VKM (unidades/kg)",
    "preparado_vkm": "Preparado VKM informado (unidades/kg)",
    "remitido_vkm": "Remitido VKM (unidades/kg)",
    "pendiente": "Pendiente (unidades/kg)",
    "diferencia_cantidad": "Diferencia VKM - SGM (unidades/kg)",
    "stock_base2": "Stock Base 2 (unidades/kg)",
    "stock_bultos": "Stock Base 2 / factor transferencia (bultos)",
    "transfer_pendiente_stock": "Transferencia pendiente informada en stock",
    "fecha_stock": "Fecha stock", "fecha_actualizacion_stock": "Actualización fuente stock",
    "saldo_vs_linea": "Stock menos pendiente de esta línea",
    "cobertura_linea": "Comparación de esta línea", "control": "Control",
}
COLUMNAS_RESUMEN = {
    "articulo": "Artículo", "descripcion": "Descripción", "proveedor": "Proveedor",
    "medida": "Unidad de medida", "lineas": "Transferencias",
    "bultos_solicitados": "Bultos solicitados (SGM o VKM)",
    "pendiente": "Pendiente seleccionado (unidades/kg)",
    "lineas_sin_saldo": "Líneas sin saldo confirmado",
    "stock_base2": "Stock Base 2 (unidades/kg)",
    "saldo_vs_pendiente": "Stock menos pendiente seleccionado",
    "fecha_stock": "Fecha stock", "fecha_actualizacion_stock": "Actualización fuente stock",
}
NOTA_STOCK = (
    "Stock informado por Base 2: foto de la fecha indicada. La comparación incluye solo las "
    "transferencias seleccionadas, sin asignar ni reservar stock entre líneas. "
    "ETR no consume pendiente; el preparado informado de una cancelada puede ser una marca de cierre."
)


def columnas_reporte(df, columnas):
    return df[[col for col in columnas if col in df]].rename(columns=columnas)


def generar_excel_transferencias(detalle, resumen, filtros: dict[str, str], generado: datetime | None = None):
    generado = generado or datetime.now(ZoneInfo("America/Argentina/Buenos_Aires"))
    libro = Workbook()
    libro.remove(libro.active)
    for nombre, datos in (("Resumen por artículo", columnas_reporte(resumen, COLUMNAS_RESUMEN)),
                          ("Detalle transferencias", columnas_reporte(detalle, COLUMNAS_DETALLE))):
        hoja = libro.create_sheet(nombre)
        ancho = max(4, len(datos.columns))
        hoja.append(["CONNEXA · Transferencias SGM / VKM · Base 2 (41)"])
        hoja.merge_cells(start_row=1, start_column=1, end_row=1, end_column=ancho)
        hoja.cell(1, 1).font = Font(size=16, bold=True, color="FFFFFF")
        hoja.cell(1, 1).fill = PatternFill("solid", fgColor="17365D")
        hoja.row_dimensions[1].height = 30
        hoja.append(["Exportado (Buenos Aires)", generado.strftime("%d/%m/%Y %H:%M:%S")])
        for filtro, valor in filtros.items():
            hoja.append([filtro, valor])
            hoja.cell(hoja.max_row, 1).font = Font(bold=True)
            hoja.merge_cells(start_row=hoja.max_row, start_column=2, end_row=hoja.max_row, end_column=ancho)
            hoja.cell(hoja.max_row, 2).alignment = Alignment(wrap_text=True, vertical="top")
            hoja.row_dimensions[hoja.max_row].height = 30
        hoja.append([NOTA_STOCK])
        hoja.merge_cells(start_row=hoja.max_row, start_column=1, end_row=hoja.max_row, end_column=ancho)
        hoja.cell(hoja.max_row, 1).alignment = Alignment(wrap_text=True, vertical="top")
        hoja.row_dimensions[hoja.max_row].height = 36
        hoja.append([])
        encabezado = hoja.max_row + 2
        hoja.append(list(datos.columns))
        for celda in hoja[encabezado]:
            celda.font = Font(bold=True, color="FFFFFF")
            celda.fill = PatternFill("solid", fgColor="17365D")
            celda.alignment = Alignment(wrap_text=True, vertical="center")
        hoja.row_dimensions[encabezado].height = 44
        if len(datos) + encabezado > 1_048_576:
            raise ValueError("El reporte supera el límite de filas de Excel. Acote el período.")
        for fila in datos.itertuples(index=False, name=None):
            valores = []
            for valor in fila:
                if pd.isna(valor):
                    valor = None
                elif isinstance(valor, str):
                    valor = ILLEGAL_CHARACTERS_RE.sub("", valor)
                elif isinstance(valor, pd.Timestamp):
                    valor = valor.to_pydatetime().replace(tzinfo=None)
                elif hasattr(valor, "item"):
                    valor = valor.item()
                valores.append(valor)
            hoja.append(valores)
        # Los textos de fuentes externas y de filtros permanecen textos en Excel.
        for fila in hoja:
            for celda in fila:
                if isinstance(celda.value, str):
                    celda.data_type = "s"
                elif isinstance(celda.value, datetime):
                    celda.number_format = "dd/mm/yyyy hh:mm"
                elif isinstance(celda.value, float):
                    celda.number_format = "#,##0.00"
        for indice, columna in enumerate(datos.columns, 1):
            hoja.column_dimensions[get_column_letter(indice)].width = min(max(len(columna) + 2, 18), 42)
        hoja.freeze_panes = f"A{encabezado + 1}"
        hoja.auto_filter.ref = f"A{encabezado}:{get_column_letter(max(1, len(datos.columns)))}{hoja.max_row}"
        hoja.sheet_view.showGridLines = False
        hoja.print_title_rows = f"1:{encabezado}"
        hoja.page_setup.orientation = "landscape"
        hoja.page_setup.paperSize = hoja.PAPERSIZE_A3
        hoja.page_setup.fitToWidth = 1
        hoja.sheet_properties.pageSetUpPr.fitToPage = True
    salida = BytesIO()
    libro.save(salida)
    return salida.getvalue()
