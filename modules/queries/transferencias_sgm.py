"""Consulta de solo lectura del circuito legacy SGM / Valkimia desde Base 2."""

from __future__ import annotations

from datetime import date, timedelta

import pandas as pd
from sqlalchemy import bindparam, text


ESTADOS = {
    "ACO": "Registrada en VKM",
    "PRE": "En preparación",
    "ENV": "Enviada",
    "REM": "Remitida",
    "ETR": "Cancelada",
    "SIN_VKM": "Sin registro en VKM",
}
CLAVE = ["id_sgm", "articulo", "sucursal_origen", "sucursal_destino"]

SQL_SUCURSALES = text("""
SELECT c_sucu_empr::int AS sucursal_destino,
       TRIM(n_sucursal) AS sucursal,
       TRIM(m_tipo_sucursal) AS tipo_sucursal
FROM src.t100_empresa_suc
WHERE TRIM(m_tipo_sucursal) IN ('M', 'P')
  AND c_sucu_empr <> 41
ORDER BY c_sucu_empr;
""")


def consulta_sgm(sucursales: tuple[int, ...], desde: date | None, hasta: date | None, ids=()):
    if not sucursales:
        raise ValueError("Se requiere al menos una sucursal Mayorista o Pueblo.")
    if (desde is None) != (hasta is None) or (desde and hasta and desde > hasta):
        raise ValueError("El período de consulta no es válido.")
    periodo = ""
    params: dict[str, object] = {"sucursales": sucursales}
    if desde is not None and hasta is not None:
        periodo = "AND p.F_ALTA >= :desde AND p.F_ALTA < :fin"
        params.update(desde=desde, fin=hasta + timedelta(days=1))
    if ids:
        periodo += " AND p.U_ID_SINCRO IN :ids"
        params["ids"] = ids
    query = text(f"""
SELECT p.U_ID_SINCRO AS id_sgm,
       CAST(p.C_ARTICULO AS bigint) AS articulo,
       CAST(p.C_SUCU_ORIG AS int) AS sucursal_origen,
       CAST(p.C_SUCU_DEST AS int) AS sucursal_destino,
       p.F_ALTA AS fecha_sgm,
       LTRIM(RTRIM(p.C_USUARIO)) AS usuario_sgm,
       LTRIM(RTRIM(p.M_ENVIADO)) AS enviado_sgm,
       CAST(p.Q_BULTOS AS float) AS bultos_sgm,
       CAST(p.Q_FACTOR AS float) AS factor_sgm
FROM dbo.T058_ARTICULOS_TRANSF_PEND p
WHERE p.C_SUCU_ORIG = 41
  AND p.C_SUCU_DEST IN :sucursales
  {periodo}
ORDER BY p.F_ALTA DESC, p.U_ID_SINCRO;
""").bindparams(bindparam("sucursales", expanding=True))
    if ids:
        query = query.bindparams(bindparam("ids", expanding=True))
    return query, params


# La vista repl.V_VALKIMIA_ESTADO_TRANFERENCIAS filtra INIFecEnt > 2026-03-01.
# Se lee su fuente para conservar las necesidades anteriores a ese corte.
VKM_SELECT = r"""
SELECT CAST(INIId AS bigint) AS id_vkm, INIIdSincro AS id_sgm,
       INIArtId AS articulo, INIDepId AS sucursal_origen,
       INIEntId AS sucursal_destino,
       LTRIM(RTRIM(INIEst)) AS estado_vkm,
       LTRIM(RTRIM(INIUsuReg)) AS usuario_solicitante,
       INIFecReg AS fecha_vkm, INIFecEst AS fecha_estado_vkm,
       INIFecEnt AS fecha_entrega,
       CAST(INIUxB AS float) AS factor_vkm,
       CAST(INICnt1 AS float) AS cantidad_vkm,
       CAST(INICnt1Pre AS float) AS preparado_vkm,
       CAST(INICnt1Rem AS float) AS remitido_vkm
FROM [DIARCO-VKMSQL\SQL2008R2].[VALKIMIA].[dbo].[IntNecIN]
"""
SQL_VKM = text(VKM_SELECT + "WHERE INIDepId = 41 AND INIIdSincro IN :ids;").bindparams(bindparam("ids", expanding=True))
SQL_VKM_PERIODO = text(VKM_SELECT + """
WHERE INIDepId = 41 AND INIEntId IN :sucursales
  AND INIFecReg >= :desde AND INIFecReg < :fin
  AND INIIdSincro > 0;
""").bindparams(bindparam("sucursales", expanding=True))

SQL_ARTICULOS = text("""
WITH proveedores AS (
    SELECT c_proveedor, MAX(TRIM(n_proveedor)) AS proveedor
    FROM src.m_10_proveedores GROUP BY c_proveedor
), compradores AS (
    SELECT c_comprador, MAX(TRIM(n_comprador)) AS comprador
    FROM src.t117_compradores GROUP BY c_comprador
)
SELECT a.c_articulo::bigint AS articulo,
       TRIM(a.n_articulo_fact) AS descripcion,
       a.c_proveedor_primario::bigint AS codigo_proveedor,
       p.proveedor,
       a.c_comprador::bigint AS codigo_comprador, c.comprador,
       CASE WHEN TRIM(a.m_vende_por_peso) = 'S' THEN 'kg' ELSE 'unidades' END AS medida,
       bs.stock AS stock_base2,
       bs.transfer_pendiente AS transfer_pendiente_stock,
       bs.factor_venta AS factor_stock,
       bs.fecha_stock, bs.fecha_extraccion AS fecha_actualizacion_stock
FROM src.t050_articulos a
LEFT JOIN proveedores p ON p.c_proveedor = a.c_proveedor_primario
LEFT JOIN compradores c ON c.c_comprador = a.c_comprador
LEFT JOIN src.base_stock_sucursal bs
  ON bs.codigo_articulo = a.c_articulo AND bs.codigo_sucursal = 41
WHERE a.c_articulo IN :articulos;
""").bindparams(bindparam("articulos", expanding=True))


def cargar_transferencias(sql_engine, pg_engine, desde: date, hasta: date):
    """Incluye solicitudes que VKM conserva aunque hayan salido de T058."""
    with pg_engine.connect() as conn:
        sucursales = pd.read_sql(SQL_SUCURSALES, conn)
    destinos = tuple(sucursales.sucursal_destino.astype(int))
    # T058 contiene pendientes actuales. Leer ese conjunto una sola vez evita
    # decenas de búsquedas remotas de filas que ya no existen en SGM.
    query, params = consulta_sgm(destinos, None, None)
    with sql_engine.connect() as conn:
        sgm_actual = pd.read_sql(query, conn, params=params)
        vk_periodo = pd.read_sql(SQL_VKM_PERIODO, conn, params={
            "sucursales": destinos, "desde": desde, "fin": hasta + timedelta(days=1),
        })
        fechas_sgm = pd.to_datetime(sgm_actual.fecha_sgm)
        en_periodo = fechas_sgm.ge(pd.Timestamp(desde)) & fechas_sgm.lt(pd.Timestamp(hasta + timedelta(days=1)))
        sgm = sgm_actual[en_periodo | sgm_actual.id_sgm.isin(vk_periodo.id_sgm)].copy()
        if sgm.empty and vk_periodo.empty:
            return pd.DataFrame()
        ids = sorted(set(sgm.id_sgm.astype(int)) | set(vk_periodo.id_sgm.astype(int)))
        # Leer todas las necesidades de cada ID para no perder estados mixtos
        # si una misma transferencia tiene registros VKM fuera del período.
        bloques = [
            pd.read_sql(SQL_VKM, conn, params={"ids": ids[i:i + 900]})
            for i in range(0, len(ids), 900)
        ]
    vkm = pd.concat(bloques, ignore_index=True)
    vkm = vkm[vkm.sucursal_destino.isin(destinos)]
    codigos = sorted(set(sgm.articulo.astype(int)) | set(vkm.articulo.astype(int)))
    with pg_engine.connect() as conn:
        articulos = pd.read_sql(
            SQL_ARTICULOS, conn,
            params={"articulos": codigos},
        )
    reporte = construir_reporte(sgm, vkm, articulos, sucursales)
    fechas = pd.to_datetime(reporte.fecha_solicitud)
    return reporte[fechas.ge(pd.Timestamp(desde)) & fechas.lt(pd.Timestamp(hasta + timedelta(days=1)))].copy()


def _valores(serie: pd.Series) -> tuple[str, ...]:
    return tuple(sorted({str(v).strip().upper() for v in serie.dropna() if str(v).strip()}))


def construir_reporte(sgm, vkm, articulos, sucursales) -> pd.DataFrame:
    """Una fila por línea SGM, incluso si hay más de una necesidad en Valkimia."""
    if sgm.empty and vkm.empty:
        return pd.DataFrame()
    out = sgm.copy()
    if not vkm.empty:
        claves_vk = vkm[CLAVE].drop_duplicates()
        huerfanas = claves_vk.merge(out[CLAVE], on=CLAVE, how="left", indicator=True)
        huerfanas = huerfanas[huerfanas._merge.eq("left_only")].drop(columns="_merge")
        if not huerfanas.empty:
            for columna in out.columns.difference(CLAVE):
                huerfanas[columna] = None
            out = pd.concat([d for d in (out, huerfanas) if not d.empty], ignore_index=True)
    out["fuente"] = out.fecha_sgm.notna().map({True: "SGM", False: "VKM (sin fila actual en SGM)"})
    if out.duplicated(CLAVE).any():
        raise ValueError("SGM devolvió claves de transferencia repetidas; revisar la fuente.")
    if articulos.duplicated("articulo").any():
        raise ValueError("Hay más de un registro de stock o maestro por artículo en Base 2.")
    out["usuario_sgm"] = out.usuario_sgm.fillna("").str.strip()
    out["enviado_sgm"] = out.enviado_sgm.fillna("").str.strip().str.upper()
    out["bultos_sgm"] = pd.to_numeric(out.bultos_sgm, errors="coerce")
    out["factor_sgm"] = pd.to_numeric(out.factor_sgm, errors="coerce")
    out["cantidad_sgm"] = out.bultos_sgm * out.factor_sgm.where(out.factor_sgm > 0)
    agrupados = pd.DataFrame()
    if not vkm.empty:
        vk = vkm.copy().drop_duplicates("id_vkm")
        vk["estado_vkm"] = vk.estado_vkm.fillna("").str.strip().str.upper().replace("", "SIN_ESTADO")
        vk["usuario_solicitante"] = vk.usuario_solicitante.fillna("").str.strip().str.upper().replace("", "SIN_USUARIO_VKM")
        for columna in ("cantidad_vkm", "preparado_vkm", "remitido_vkm"):
            vk[columna] = pd.to_numeric(vk[columna], errors="coerce")
        vk["factor_vkm"] = pd.to_numeric(vk["factor_vkm"], errors="coerce")
        for columna in ("fecha_vkm", "fecha_estado_vkm", "fecha_entrega"):
            vk[columna] = pd.to_datetime(vk[columna], errors="coerce")
        vk["bultos_vkm"] = vk.cantidad_vkm / vk.factor_vkm.where(vk.factor_vkm > 0)
        vk["pendiente"] = (vk.cantidad_vkm - vk.remitido_vkm.fillna(0)).clip(lower=0)
        vk.loc[vk.estado_vkm.isin(["ENV", "REM", "ETR"]), "pendiente"] = 0.
        vk.loc[~vk.estado_vkm.isin(["ACO", "PRE", "ENV", "REM", "ETR"]), "pendiente"] = float("nan")
        agrupados = vk.groupby(CLAVE, dropna=False, as_index=False).agg(
            id_vkm=("id_vkm", lambda s: ", ".join(str(int(v)) for v in s)),
            registros_vkm=("id_vkm", "size"), estados=("estado_vkm", _valores),
            usuarios_solicitantes=("usuario_solicitante", _valores),
            fecha_vkm=("fecha_vkm", "min"), fecha_estado_vkm=("fecha_estado_vkm", "max"),
            fecha_entrega=("fecha_entrega", "max"),
            cantidad_vkm=("cantidad_vkm", lambda s: s.sum(min_count=1)),
            preparado_vkm=("preparado_vkm", lambda s: s.sum(min_count=1)),
            remitido_vkm=("remitido_vkm", lambda s: s.sum(min_count=1)),
            factor_vkm=("factor_vkm", lambda s: s.dropna().iloc[0] if s.nunique() == 1 else float("nan")),
            bultos_vkm=("bultos_vkm", lambda s: s.sum(min_count=len(s))),
            pendiente=("pendiente", lambda s: s.sum(min_count=len(s))),
        )
        agrupados["estado_vkm"] = agrupados.estados.map(" / ".join)
        agrupados["usuario_solicitante"] = agrupados.usuarios_solicitantes.map(" / ".join)
    if not agrupados.empty:
        out = out.merge(agrupados, on=CLAVE, how="left", validate="one_to_one")
    else:
        for col in ("id_vkm", "registros_vkm", "estados", "estado_vkm", "usuarios_solicitantes",
                    "usuario_solicitante", "fecha_vkm", "fecha_estado_vkm", "fecha_entrega",
                    "cantidad_vkm", "preparado_vkm", "remitido_vkm", "factor_vkm", "bultos_vkm", "pendiente"):
            out[col] = None
    sin_vk = out.registros_vkm.isna()
    out["registros_vkm"] = out.registros_vkm.fillna(0).astype(int)
    for col, default in (("estados", ("SIN_VKM",)), ("usuarios_solicitantes", ("SIN_VKM",))):
        out[col] = out[col].apply(lambda v: v if isinstance(v, tuple) else default)
    out["estado_vkm"] = out.estado_vkm.fillna("SIN_VKM")
    out["usuario_solicitante"] = out.usuario_solicitante.fillna("SIN_VKM")
    out["pendiente"] = pd.to_numeric(out.pendiente, errors="coerce")
    # Enviado=S sin retorno no demuestra saldo pendiente ni despacho físico.
    no_enviado = sin_vk & out.enviado_sgm.eq("N")
    out.loc[no_enviado, "pendiente"] = out.loc[no_enviado, "cantidad_sgm"]
    out["control"] = ""
    out.loc[out.fuente.ne("SGM"), "control"] = "Sin fila actual en SGM; conservada por VKM"
    out.loc[sin_vk & ~no_enviado, "control"] = "SGM enviado sin registro VKM; conciliar"
    out.loc[no_enviado, "control"] = "Pendiente de envío a VKM"
    out.loc[out.registros_vkm.gt(1), "control"] = "Múltiples necesidades VKM; revisar"
    out["diferencia_cantidad"] = out.cantidad_vkm - out.cantidad_sgm
    out["fecha_solicitud"] = pd.to_datetime(out.fecha_sgm).fillna(pd.to_datetime(out.fecha_vkm))
    out["bultos_solicitados"] = out.bultos_sgm.fillna(pd.to_numeric(out.bultos_vkm))
    factor = out.factor_sgm.where(out.factor_sgm > 0).fillna(pd.to_numeric(out.factor_vkm).where(pd.to_numeric(out.factor_vkm) > 0))
    out = out.merge(articulos, on="articulo", how="left", validate="many_to_one")
    out = out.merge(sucursales, on="sucursal_destino", how="left", validate="many_to_one")
    for columna in ("stock_base2", "factor_stock"):
        out[columna] = pd.to_numeric(out[columna], errors="coerce")
    out["stock_bultos"] = out.stock_base2 / factor
    out["saldo_vs_linea"] = out.stock_base2 - out.pendiente
    out["cobertura_linea"] = "Sin saldo confirmado"
    evaluable = out.stock_base2.notna() & out.pendiente.notna() & out.pendiente.gt(0)
    out.loc[evaluable & out.saldo_vs_linea.ge(0), "cobertura_linea"] = "Alcanza para esta línea"
    out.loc[evaluable & out.saldo_vs_linea.lt(0), "cobertura_linea"] = "Stock insuficiente"
    out.loc[out.pendiente.eq(0), "cobertura_linea"] = "Sin pendiente"
    out.loc[out.stock_base2.isna(), "cobertura_linea"] = "Sin dato de stock"
    return out


def filtrar_reporte(df, compradores=(), proveedores=(), destinos=(), usuarios=(), estados=(), buscar=""):
    out = df.copy()
    for columna, valores in (("codigo_comprador", compradores), ("codigo_proveedor", proveedores),
                             ("sucursal_destino", destinos)):
        if valores:
            out = out[out[columna].isin(valores)]
    for columna, valores in (("usuarios_solicitantes", usuarios), ("estados", estados)):
        if valores:
            seleccion = {v.strip().upper() for v in valores}
            out = out[out[columna].map(lambda codigos: bool(seleccion.intersection(codigos)))]
    if buscar.strip():
        texto = buscar.strip()
        mask = pd.Series(False, index=out.index)
        for columna in ("id_sgm", "id_vkm", "articulo", "descripcion"):
            mask |= out[columna].astype("string").str.contains(texto, case=False, regex=False, na=False)
        out = out[mask]
    return out.copy()


def resumen_articulos(df) -> pd.DataFrame:
    """El stock de la 41 se muestra una vez por SKU; nunca se suma por destino."""
    if df.empty:
        return pd.DataFrame()
    return df.groupby("articulo", as_index=False).agg(
        descripcion=("descripcion", "first"), proveedor=("proveedor", "first"),
        medida=("medida", "first"), lineas=("id_sgm", "size"),
        bultos_solicitados=("bultos_solicitados", lambda s: s.sum(min_count=len(s))),
        pendiente=("pendiente", lambda s: s.sum(min_count=len(s))),
        lineas_sin_saldo=("pendiente", lambda s: int(s.isna().sum())),
        stock_base2=("stock_base2", "first"), fecha_stock=("fecha_stock", "first"),
        fecha_actualizacion_stock=("fecha_actualizacion_stock", "first"),
    ).assign(saldo_vs_pendiente=lambda d: d.stock_base2 - d.pendiente)
