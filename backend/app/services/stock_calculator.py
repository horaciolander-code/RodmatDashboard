"""
Stock Calculator - Ported from V1 data_model.py
Handles combo decomposition, shipped component aggregation, and stock KPI calculation.
pandas/numpy imported lazily inside functions to reduce Railway startup memory.
"""
from __future__ import annotations
from datetime import datetime, timedelta
from sqlalchemy.orm import Session

from app.models.sales import SalesOrder
from app.models.combo import Combo, ComboItem
from app.models.product import Product
from app.models.inventory import InitialInventory, IncomingStock


def _build_combo_dict(db: Session, store_id: str) -> dict:
    from sqlalchemy import text
    rows = db.execute(text("""
        SELECT c.combo_sku, p.name AS product_name, p.id AS product_id, ci.quantity
        FROM combos c
        JOIN combo_items ci ON ci.combo_id = c.id
        JOIN products p ON p.id = ci.product_id
        WHERE c.store_id = :sid
    """), {"sid": store_id}).fetchall()
    combo_dict: dict = {}
    for r in rows:
        combo_dict.setdefault(r.combo_sku, []).append({
            "product": r.product_name,
            "product_id": r.product_id,
            "units": r.quantity,
        })
    return combo_dict


# ── orders_df cache ─────────────────────────────────────────────────────────
# Heavy 23K+ row full-table read; without caching the same scan ran 1389x in
# prod (May 2026 audit). Cache the result per store_id for 10 min; invalidated
# on every import/delete via clear_orders_df_cache().
from datetime import datetime as _dt
_orders_df_cache: dict = {}        # {store_id: (ts, DataFrame)}
_ORDERS_DF_TTL = 600               # 10 min


def clear_orders_df_cache(store_id: str | None = None) -> int:
    """Drop cached orders DataFrame(s). If store_id is None, clears all."""
    if store_id is None:
        n = len(_orders_df_cache)
        _orders_df_cache.clear()
        return n
    if store_id in _orders_df_cache:
        del _orders_df_cache[store_id]
        return 1
    return 0


def _evict_stale_orders_df_cache() -> int:
    """Drop entries older than the TTL. Called by the periodic scheduler."""
    now = _dt.now()
    stale = [sid for sid, (ts, _) in _orders_df_cache.items()
             if (now - ts).total_seconds() >= _ORDERS_DF_TTL]
    for sid in stale:
        del _orders_df_cache[sid]
    return len(stale)


def _load_orders_df(db: Session, store_id: str):
    """Full sales_orders DataFrame for a store. Cached per store_id (TTL 10min).
    Returns a .copy() so callers may mutate freely without touching the cache."""
    import pandas as pd
    cached = _orders_df_cache.get(store_id)
    if cached is not None:
        ts, df_cached = cached
        if (_dt.now() - ts).total_seconds() < _ORDERS_DF_TTL:
            return df_cached.copy() if not df_cached.empty else df_cached

    from sqlalchemy import text
    result = db.execute(text("""
        SELECT
            tiktok_order_id          AS "Order ID",
            sku                      AS "SKU ID",
            seller_sku               AS "Seller SKU",
            product_name             AS "Product Name",
            COALESCE(quantity, 1)    AS "Quantity",
            status                   AS "Order Status",
            substatus                AS "Order Substatus",
            order_date               AS "Order_Date",
            created_time             AS "Created Time",
            shipped_time             AS "Shipped Time",
            COALESCE(sku_subtotal_after_discount, 0) AS "SKU Subtotal After Discount",
            COALESCE(order_amount, 0)                AS "Order Amount",
            COALESCE(order_refund_amount, 0)         AS "Order Refund Amount",
            COALESCE(shipping_fee_after_discount, 0) AS "Shipping Fee After Discount",
            COALESCE(original_shipping_fee, 0)       AS "Original Shipping Fee",
            COALESCE(sku_seller_discount, 0)         AS "SKU Seller Discount",
            COALESCE(sku_platform_discount, 0)       AS "SKU Platform Discount",
            cancelation_return_type  AS "Cancelation/Return Type",
            fulfillment_type         AS "Fulfillment Type",
            buyer_username           AS "Buyer Username",
            variation                AS "Variation",
            state                    AS "State",
            city                     AS "City",
            COALESCE(platform, 'tiktok') AS "Platform",
            brand_id                 AS "Brand ID"
        FROM sales_orders
        WHERE store_id = :sid
    """), {"sid": store_id})
    rows = result.fetchall()
    if not rows:
        df = pd.DataFrame()
    else:
        df = pd.DataFrame(rows, columns=result.keys())
        df["Order_Date"]    = pd.to_datetime(df["Order_Date"],    errors="coerce")
        df["Created Time"]  = pd.to_datetime(df["Created Time"],  errors="coerce")
        df["Shipped Time"]  = pd.to_datetime(df["Shipped Time"],  errors="coerce")
        df["SKU_ID_Clean"]  = df["Seller SKU"].fillna(df["SKU ID"]).astype(str).str.strip()

    _orders_df_cache[store_id] = (_dt.now(), df)
    return df.copy() if not df.empty else df


def _clave_de_combo(df, combo_dict: dict):
    """Con que se busca el combo de cada linea. El ID del anuncio manda.

    `sales_orders.sku` guarda el identificador que da la plataforma -- el
    "SKU ID" de TikTok y el numerico de TEMU -- y es el unico dato que
    distingue dos anuncios distintos con el mismo seller SKU. AV-BMBW cuelga
    de dos: uno son tres frascos y el otro tres frascos + tres roll-on.
    Descontando por las letras los dos restaban tres perfumes y los roll-on
    no los quitaba nadie.

    La clave lleva el canal delante (`tiktok:1732...`) porque `combos` no
    tiene columna de plataforma y los dos IDs son numeros pelados: sin el
    canal, un numero que coincidiera haria que el combo de un anuncio de
    TikTok descontara en una venta de TEMU.

    Es la misma regla que `empaquetado.clave_de_combo`, y
    `backend/tests/test_empaquetado.py` compara los dos lados caso a caso.
    Si se separan, el almacen empaqueta una cosa y el stock descuenta otra.
    """
    import pandas as pd
    if "SKU ID" not in df.columns:
        return df["SKU_ID_Clean"]
    canal = (df["Platform"].astype(str).str.strip().str.lower()
             if "Platform" in df.columns
             else pd.Series("tiktok", index=df.index))
    canal = canal.where(canal.ne("") & canal.ne("nan"), "tiktok")
    bruto = df["SKU ID"].astype(str).str.strip()
    anuncio = (canal + ":" + bruto).where(bruto.ne("") & bruto.ne("nan"), "")
    return anuncio.where(anuncio.isin(combo_dict), df["SKU_ID_Clean"])


def decompose_orders(df, combo_dict: dict, db: Session = None, store_id: str = None):
    import pandas as pd
    if df.empty:
        df = df.copy()
        df["ComponentKey"] = df["SKU_ID_Clean"]
        df["ComponentQty"] = df["Quantity"]
        df["Is_Combo"] = False
        return df

    # Doble-descuento guard (Amazon/Walmart):
    # parse_amazon_txt / parse_walmart_xlsx expanden quantity ×units_per_sale al
    # insertar sales_orders SI el SKU está en amazon_sku_map / walmart_sku_map.
    # Si además ese SKU está en combos con combo_units>1, aplicar aquí la
    # descomposición doblaría el descuento (bug detectado con AV-BSS/2: sistema
    # descontaba 4 unidades por pack cuando debía 2).
    # Regla: skip combos SOLO cuando el SKU está también en el sku_map de su
    # plataforma. Los SKUs Amazon/Walmart en combos pero NO en sku_map (ej.
    # AV-BSP, AV-ID/3, AV-FP/2) SÍ deben usar combos como antes — su quantity
    # NO fue expandida en el parser.
    # Protección: si db es None (caller no pasó BD), asumimos que ningún SKU
    # está en sku_map (comportamiento pre-fix, todos usan combos como siempre).
    if db is not None and store_id:
        from sqlalchemy import text as _sql_text
        _amz = db.execute(_sql_text("SELECT amazon_sku FROM amazon_sku_map WHERE store_id = :sid"),
                          {"sid": store_id}).fetchall()
        _wmt = db.execute(_sql_text("SELECT walmart_sku FROM walmart_sku_map WHERE store_id = :sid"),
                          {"sid": store_id}).fetchall()
        amz_expanded_skus = {r[0] for r in _amz}
        wmt_expanded_skus = {r[0] for r in _wmt}
    else:
        amz_expanded_skus = set()
        wmt_expanded_skus = set()

    platform_col = df["Platform"].astype(str).str.lower() if "Platform" in df.columns else pd.Series("tiktok", index=df.index)
    already_expanded = (
        ((platform_col == "amazon")  & df["SKU_ID_Clean"].isin(amz_expanded_skus)) |
        ((platform_col == "walmart") & df["SKU_ID_Clean"].isin(wmt_expanded_skus))
    )
    clave = _clave_de_combo(df, combo_dict)
    is_combo = clave.isin(combo_dict) & ~already_expanded

    # Non-combo rows — vectorized, no iteration
    non_combo = df[~is_combo].copy()
    pname = non_combo["Product Name"].astype(str).str.strip()
    non_combo["ComponentKey"] = pname.where(pname.ne("") & pname.ne("nan"), non_combo["SKU_ID_Clean"])
    non_combo["ComponentQty"] = non_combo["Quantity"]
    non_combo["Is_Combo"] = False

    # Combo rows — iterate only this small subset
    combo_rows = []
    for idx, order in df[is_combo].iterrows():
        for comp in combo_dict[clave.loc[idx]]:
            row = order.copy()
            row["ComponentKey"] = comp["product"]
            row["ComponentQty"] = order["Quantity"] * comp["units"]
            row["Is_Combo"] = True
            combo_rows.append(row)

    if combo_rows:
        return pd.concat([non_combo, pd.DataFrame(combo_rows)], ignore_index=True)
    return non_combo


PLATAFORMAS = ("tiktok", "amazon", "walmart", "temu")


def _solo_plataforma(df, plataforma):
    """Deja solo las ventas de un canal. Sin canal, devuelve el frame entero.

    Se usa únicamente sobre las filas de VENTA, nunca sobre el stock: el
    almacén es uno solo y no se puede partir por canal. Lo que cambia al
    filtrar son las unidades vendidas y todo lo que se deriva de ellas.

    Las filas de combo se construyen con `order.copy()`, así que conservan su
    `Platform`: filtrar aquí no se come las ventas de packs.

    Sin la columna `Platform` el histórico es de TikTok, que es de donde viene
    todo lo anterior a la multiplataforma — es lo mismo que asume el SQL con
    `COALESCE(platform, 'tiktok')`.
    """
    import pandas as pd
    if not plataforma:
        return df
    if df.empty:
        return df
    if "Platform" in df.columns:
        col = df["Platform"].astype(str).str.strip().str.lower()
    else:
        col = pd.Series("tiktok", index=df.index)
    return df[col == str(plataforma).strip().lower()]


def _sin_cancelar(df):
    """True donde la orden no tiene tipo de cancelación/devolución registrado."""
    col = df["Cancelation/Return Type"]
    return col.isin(["nan", "", "None", None]) | col.isna()


def _ya_salio_del_almacen(df):
    """True donde consta que la mercancía salió físicamente: hay Shipped Time.

    Solo cuenta la marca de tiempo, NO el estado. El estado no vale como prueba
    aquí: cuando se llama a esta función el frame ya está filtrado a
    `Shipped Time notna | estado de envío`, así que mirar también el estado
    devolvería todo True y el filtro de devoluciones no descartaría nada —
    equivaldría a borrarlo. Con solo Shipped Time, una orden cancelada antes de
    salir sigue sin descontar aunque arrastre un estado de envío.

    Sin la columna no hay prueba de salida: se devuelve False y manda
    `_sin_cancelar`. Amazon y Walmart no escriben Shipped Time, pero tampoco
    escriben cancelación, así que no les afecta.
    """
    import pandas as pd
    if "Shipped Time" not in df.columns:
        return pd.Series(False, index=df.index)
    return df["Shipped Time"].notna()


def build_shipped_components(decomposed, initial_date):
    import pandas as pd
    df = decomposed.copy()
    df = df[df["Order_Date"] >= initial_date]

    shipped_statuses = ["Delivered", "Shipped", "Completed"]
    if "Order Status" in df.columns:
        mask_status = df["Order Status"].astype(str).str.strip().isin(shipped_statuses)
    else:
        mask_status = pd.Series(True, index=df.index)

    if "Shipped Time" in df.columns:
        mask_shipped = df["Shipped Time"].notna()
        df = df[mask_shipped | mask_status]
    else:
        df = df[mask_status]

    if "Cancelation/Return Type" in df.columns:
        # Una orden que YA salió del almacén descuenta stock aunque después se
        # registre Return/Refund: la mercancía se envió físicamente. Descartarla
        # fugaba 620 u en 2026 (Far Away Original 101, Imari Skin Softener 85,
        # Far Away Skin Softener 67, Imari EDP 35, Wild Country Deo 34...).
        # Solo se ignoran las cancelaciones PREVIAS al envío, que nunca salieron.
        df = df[_sin_cancelar(df) | _ya_salio_del_almacen(df)]

    shipped = df.groupby("ComponentKey").agg(QtyShipped=("ComponentQty", "sum")).reset_index()
    return shipped


def build_pending_components(decomposed, initial_date):
    """Unidades YA VENDIDAS que todavia no han salido del almacen.

    No descuentan stock real: un pendiente puede cancelarse, y por eso se
    dejaron fuera desde el principio. Pero hay que VERLAS. Con varios canales
    vendiendo del mismo almacen se puede comprometer dos veces la misma
    unidad y no enterarse hasta que no hay que servir.

    Se define por EXCLUSION, no por lista de estados: pendiente es todo lo que
    no esta cancelado, no consta enviado y no tiene fecha de salida. Asi, si
    manana un canal inventa un estado nuevo, cuenta solo — que es el lado
    seguro del error. Con una lista cerrada, el estado nuevo desapareceria en
    silencio, que es justo lo que no queremos de una alerta.

    Hoy esto cubre: 'To ship' y 'Pending' (TikTok), 'Unshipped' y 'Pending'
    (TEMU), 'Awaiting Shipment' (Amazon).
    """
    import pandas as pd
    df = decomposed.copy()
    if df.empty:
        return pd.DataFrame(columns=["ComponentKey", "PendienteDeEnviar"])
    df = df[df["Order_Date"] >= initial_date]

    if "Order Status" in df.columns:
        est = df["Order Status"].astype(str).str.strip().str.lower()
        # Fuera lo cancelado y fuera lo que ya salio.
        df = df[~est.str.contains("cancel", na=False)]
        est = est.loc[df.index]
        df = df[~est.isin({e.lower() for e in ("Delivered", "Shipped", "Completed")})]

    if "Shipped Time" in df.columns:
        # Con marca de salida ya no esta pendiente, diga lo que diga el estado.
        df = df[df["Shipped Time"].isna()]

    if "Cancelation/Return Type" in df.columns:
        df = df[_sin_cancelar(df)]

    if df.empty:
        return pd.DataFrame(columns=["ComponentKey", "PendienteDeEnviar"])
    return (df.groupby("ComponentKey")
              .agg(PendienteDeEnviar=("ComponentQty", "sum"))
              .reset_index())


def _filter_orders_by_brand(db, store_id: str, df, brand_slug):
    """Filtra un df de ordenes por marca usando la columna "Brand ID".
    2026-09-20: fail-closed — marca desconocida devuelve vacio."""
    if not brand_slug or df is None or df.empty:
        return df
    from sqlalchemy import text as _t
    r = db.execute(_t("SELECT id FROM brands WHERE store_id=:sid AND slug=:s"),
                   {"sid": store_id, "s": brand_slug}).fetchone()
    if not r or "Brand ID" not in df.columns:
        return df.iloc[0:0]
    return df[df["Brand ID"].astype(str) == str(r[0])].reset_index(drop=True)


def get_unknown_combo_skus(db: Session, store_id: str, brand_slug: str | None = None) -> list:
    """Devuelve SKUs vistos en sales_orders que NO están mapeados a producto.
    Un SKU está 'mapeado' si está en combos.combo_sku, walmart_sku_map.walmart_sku,
    o amazon_sku_map.amazon_sku. (Comparación case-insensitive sobre el SKU literal.)
    Los SKUs no mapeados aparecen en el banner para que el operador los asigne.
    """
    from sqlalchemy import text as _text
    orders_df = _load_orders_df(db, store_id)
    orders_df = _filter_orders_by_brand(db, store_id, orders_df, brand_slug)  # 2026-09-20
    if orders_df is None or orders_df.empty:
        return []

    combo_dict = _build_combo_dict(db, store_id)
    known_combo_lower = {k.strip().lower() for k in combo_dict.keys()}

    # walmart_sku_map + amazon_sku_map: mapeos 1-a-1 platform SKU → product_id
    wmap_rows = db.execute(_text(
        "SELECT walmart_sku FROM walmart_sku_map WHERE store_id = :sid"
    ), {"sid": store_id}).fetchall()
    known_walmart_lower = {r.walmart_sku.strip().lower() for r in wmap_rows if r.walmart_sku}
    amap_rows = db.execute(_text(
        "SELECT amazon_sku FROM amazon_sku_map WHERE store_id = :sid"
    ), {"sid": store_id}).fetchall()
    known_amazon_lower = {r.amazon_sku.strip().lower() for r in amap_rows if r.amazon_sku}

    products = db.query(Product).filter(Product.store_id == store_id).all()
    known_product_lower = {p.name.strip().lower() for p in products}
    # NOTE: products.sku NOT included intentionally — un SKU en products.sku que
    # no esté en combos sigue siendo 'sin asignar' (combo nuevo aunque el producto exista).
    known_lower = known_combo_lower | known_product_lower | known_walmart_lower | known_amazon_lower

    # Por la MISMA clave con la que se descuenta, no por el seller SKU: un
    # anuncio con combo propio ya no sale como "sin asignar" aunque sus
    # letras no esten dadas de alta en ningun sitio.
    #
    # Lo que esta pantalla sigue sin ver es el anuncio SIN combo propio cuyo
    # seller SKU si existe: descuenta, aunque puede que lo que no es suyo.
    # Ese caso no es "sin asignar", es una colision, y lo saca
    # `colision_skus`.
    claves = _clave_de_combo(orders_df, combo_dict).astype(str).str.strip()
    conocida = claves.str.lower().isin(known_lower)
    df = orders_df[claves.ne('') & claves.ne('nan') & ~conocida].copy()
    if df.empty:
        return []
    df['SKU_ID_Clean'] = claves[df.index]
    summary = df.groupby('SKU_ID_Clean').agg(
        product_name=('Product Name', 'first'),
        order_count=('Order ID', 'nunique'),
        total_qty=('Quantity', 'sum'),
    ).reset_index().rename(columns={'SKU_ID_Clean': 'seller_sku'})

    return summary.sort_values('order_count', ascending=False).to_dict(orient='records')


def get_sku_origins(db: Session, store_id: str, brand_slug: str | None = None) -> list:
    """Todos los SKUs vistos en sales_orders con su PROCEDENCIA.

    origin:
      'Combo'        -> resuelto por combos.combo_sku (descuenta por desglose)
      'Mapa Amazon'  -> resuelto por amazon_sku_map  (qty ya expandida en el parser)
      'Mapa Walmart' -> resuelto por walmart_sku_map (qty ya expandida en el parser)
      'Nombre'       -> el titulo del listing coincide con products.name (FRAGIL:
                        si alguien edita el titulo en el marketplace deja de descontar)
      'SIN ASIGNAR'  -> no descuenta stock

    Pensado para la pantalla Gestion Combos: permite filtrar por plataforma y ver
    por que via se esta resolviendo cada SKU, no solo los que faltan.
    """
    from sqlalchemy import text as _text
    orders_df = _load_orders_df(db, store_id)
    orders_df = _filter_orders_by_brand(db, store_id, orders_df, brand_slug)  # 2026-09-20
    if orders_df is None or orders_df.empty:
        return []

    combo_dict_origins = _build_combo_dict(db, store_id)
    combo_lower = {k.strip().lower() for k in combo_dict_origins}
    amz = {r[0].strip().lower() for r in db.execute(_text(
        "SELECT amazon_sku FROM amazon_sku_map WHERE store_id = :sid"),
        {"sid": store_id}).fetchall() if r[0]}
    wmt = {r[0].strip().lower() for r in db.execute(_text(
        "SELECT walmart_sku FROM walmart_sku_map WHERE store_id = :sid"),
        {"sid": store_id}).fetchall() if r[0]}
    prod_lower = {p.name.strip().lower()
                  for p in db.query(Product).filter(Product.store_id == store_id).all()}

    df = orders_df.copy()
    if "Platform" not in df.columns:
        df["Platform"] = "tiktok"
    df["_plat"] = df["Platform"].astype(str).str.lower().fillna("tiktok")
    # Por la MISMA clave con la que se descuenta: si el anuncio tiene combo
    # propio, la fila sale a su nombre. Agrupando por el seller SKU, los dos
    # anuncios de AV-BMBW salian en una sola linea y la pantalla decia
    # "Combo" aunque uno de los dos no descontara lo suyo.
    df["_sku"] = _clave_de_combo(df, combo_dict_origins).astype(str).str.strip()
    df = df[df["_sku"].ne("") & df["_sku"].ne("nan")]
    if df.empty:
        return []

    summary = df.groupby(["_sku", "_plat"]).agg(
        product_name=("Product Name", "first"),
        order_count=("Order ID", "nunique"),
        total_qty=("Quantity", "sum"),
    ).reset_index()

    def _origin(row) -> str:
        sk = row["_sku"].lower()
        plat = row["_plat"]
        # el sku_map manda sobre el combo: el parser ya expandio la cantidad
        if plat == "amazon" and sk in amz:
            return "Mapa Amazon"
        if plat == "walmart" and sk in wmt:
            return "Mapa Walmart"
        if sk in combo_lower:
            return "Combo"
        if str(row["product_name"]).strip().lower() in prod_lower:
            return "Nombre"
        return "SIN ASIGNAR"

    summary["origin"] = summary.apply(_origin, axis=1)
    summary["deducts"] = summary["origin"].ne("SIN ASIGNAR")
    summary = summary.rename(columns={"_sku": "seller_sku", "_plat": "platform"})
    return summary.sort_values(
        ["deducts", "total_qty"], ascending=[True, False]
    ).to_dict(orient="records")


def calculate_stock(db: Session, store_id: str, coverage_days: int = 30, platform: str | None = None):
    """Stock e indicadores de venta por producto.

    `platform` acota SOLO las columnas de venta (Sales_*, AvgVentas*,
    SellThroughRate y la cobertura que se deriva de ellas). El stock físico
    —Initial_Stock, QtyShipped, StockActualizado, Stock_Warehouse, Stock_FBT,
    ValorInventario— se calcula SIEMPRE con todos los canales: el almacén es
    uno solo y repartirlo por canal sería inventarse un número.

    Ojo con usarlo para decidir compras: con un canal seleccionado la
    velocidad baja, la cobertura sube y `Unid_a_comprar` sale corto. Por eso
    la pestaña de reabastecimiento del dashboard va fija en «todas».
    """
    import pandas as pd
    import numpy as np

    combo_dict = _build_combo_dict(db, store_id)
    orders_df = _load_orders_df(db, store_id)

    from app.models.store import Store
    store = db.query(Store).filter(Store.id == store_id).first()
    initial_date_str = "2026-01-01"
    if store and store.settings and "initial_inventory_date" in store.settings:
        initial_date_str = store.settings["initial_inventory_date"]
    initial_date = pd.to_datetime(initial_date_str)
    today = pd.Timestamp.now()
    days_since_start = max(1, (today - initial_date).days)
    actual_30d = min(30, days_since_start)
    actual_60d = min(60, days_since_start)
    weeks_30d = max(1, actual_30d / 7)
    weeks_60d = max(1, actual_60d / 7)

    if not orders_df.empty:
        decomposed = decompose_orders(orders_df, combo_dict, db=db, store_id=store_id)
        if "Fulfillment Type" in decomposed.columns:
            decomposed["Is_FBT"] = decomposed["Fulfillment Type"].astype(str).str.lower().str.contains("tiktok", na=False)
        else:
            decomposed["Is_FBT"] = False
        shipped = build_shipped_components(decomposed, initial_date)
    else:
        decomposed = pd.DataFrame()
        shipped = pd.DataFrame(columns=["ComponentKey", "QtyShipped"])

    from sqlalchemy import text as _text
    _inv = db.execute(_text("""
        SELECT p.name AS product_name, p.id AS product_id, p.category, p.brand_id, ii.quantity
        FROM initial_inventory ii
        JOIN products p ON p.id = ii.product_id
        WHERE ii.store_id = :sid
    """), {"sid": store_id}).fetchall()
    if _inv:
        inv_rows = [{"ProductKey": r.product_name.strip().lower(),
                     "ProductoNombre": r.product_name,
                     "Initial_Stock": r.quantity,
                     "Tipo": r.category,
                     "Brand_ID": r.brand_id,
                     "product_id": r.product_id} for r in _inv]
        inv_stock = pd.DataFrame(inv_rows).groupby("ProductKey").agg(
            Initial_Stock=("Initial_Stock", "sum"),
            Tipo=("Tipo", "first"),
            ProductoNombre=("ProductoNombre", "first"),
            Brand_ID=("Brand_ID", "first"),
            product_id=("product_id", "first"),
        ).reset_index()
    else:
        inv_stock = pd.DataFrame(columns=["ProductKey", "Initial_Stock", "Tipo", "ProductoNombre", "Brand_ID", "product_id"])
    _inc = db.execute(_text("""
        SELECT p.name AS product_name, COALESCE(i.status, 'pending') AS status, i.qty_ordered
        FROM incoming_stock i
        JOIN products p ON p.id = i.product_id
        WHERE i.store_id = :sid
    """), {"sid": store_id}).fetchall()
    if _inc:
        inc_rows = [{"_pk": r.product_name.strip().lower(), "_status": r.status.strip(), "qty": r.qty_ordered}
                    for r in _inc]
        pending_df = pd.DataFrame(inc_rows)
    else:
        pending_df = pd.DataFrame(columns=["_pk", "_status", "qty"])

    if not pending_df.empty:
        pending_df["_status_lower"] = pending_df["_status"].str.lower().str.strip()
        # V1 adds both Recibido and Ajuste (Ajuste can be negative) to Initial_Stock
        recibido = pending_df[pending_df["_status_lower"].isin(["recibido", "ajuste"])]
        if not recibido.empty:
            rec_agg = recibido.groupby("_pk")["qty"].sum().reset_index()
            rec_agg.columns = ["ProductKey", "Recibido_Add"]
            inv_stock = inv_stock.merge(rec_agg, on="ProductKey", how="left")
            inv_stock["Recibido_Add"] = inv_stock["Recibido_Add"].fillna(0)
            inv_stock["Initial_Stock"] = inv_stock["Initial_Stock"] + inv_stock["Recibido_Add"]
            inv_stock.drop(columns=["Recibido_Add"], inplace=True)

        # Exclude received, cancelled, and adjustment entries — only active orders count
        EXCLUDE = {"recibido", "cancelado", "cancelled", "ajuste"}
        pendiente_active = pending_df[~pending_df["_status_lower"].isin(EXCLUDE)]
        pend_agg = pendiente_active.groupby("_pk")["qty"].sum().reset_index() if not pendiente_active.empty else pd.DataFrame(columns=["_pk", "qty"])
        pend_agg.columns = ["ProductKey", "PedidosPendiente"] if not pend_agg.empty else ["ProductKey", "PedidosPendiente"]
    else:
        pend_agg = pd.DataFrame(columns=["ProductKey", "PedidosPendiente"])

    shipped["ProductKey"] = shipped["ComponentKey"].str.strip().str.lower()
    shipped_agg = shipped.groupby("ProductKey")["QtyShipped"].sum().reset_index()

    stock = inv_stock.merge(shipped_agg, on="ProductKey", how="left")
    stock["QtyShipped"] = stock["QtyShipped"].fillna(0)
    stock["StockActualizado"] = stock["Initial_Stock"] - stock["QtyShipped"]

    # FBT inventory split: Stock_Warehouse and Stock_FBT
    _fbt_rows = db.execute(_text("""
        SELECT goods_name, SUM(total_units) AS total_units
        FROM fbt_inventory
        WHERE store_id = :sid AND goods_name IS NOT NULL
        GROUP BY goods_name
    """), {"sid": store_id}).fetchall()
    fbt_inv_map = {r.goods_name.strip().lower(): r.total_units for r in _fbt_rows} if _fbt_rows else {}
    stock["FBT_Sent"] = stock["ProductKey"].map(fbt_inv_map).fillna(0)

    if not decomposed.empty:
        _sd = decomposed[decomposed["Order_Date"] >= initial_date].copy()
        _s_statuses = {"Delivered", "Shipped", "Completed"}
        if "Order Status" in _sd.columns:
            _mask_s = _sd["Order Status"].astype(str).str.strip().isin(_s_statuses)
            if "Shipped Time" in _sd.columns:
                _sd = _sd[_sd["Shipped Time"].notna() | _mask_s]
            else:
                _sd = _sd[_mask_s]
        if "Cancelation/Return Type" in _sd.columns:
            # Mismo criterio que build_shipped_components: lo enviado descuenta
            # aunque luego haya Return/Refund (ver comentario allí).
            _sd = _sd[_sin_cancelar(_sd) | _ya_salio_del_almacen(_sd)]
        _is_fbt_mask = _sd["Is_FBT"] if "Is_FBT" in _sd.columns else pd.Series(False, index=_sd.index)
        _wh_agg = _sd[~_is_fbt_mask].groupby("ComponentKey").agg(QtyShipped_WH=("ComponentQty", "sum")).reset_index()
        _wh_agg["ProductKey"] = _wh_agg["ComponentKey"].str.strip().str.lower()
        _fbt_agg = _sd[_is_fbt_mask].groupby("ComponentKey").agg(QtyShipped_FBT=("ComponentQty", "sum")).reset_index()
        _fbt_agg["ProductKey"] = _fbt_agg["ComponentKey"].str.strip().str.lower()
        stock = stock.merge(_wh_agg[["ProductKey", "QtyShipped_WH"]], on="ProductKey", how="left")
        stock["QtyShipped_WH"] = stock["QtyShipped_WH"].fillna(0)
        stock = stock.merge(_fbt_agg[["ProductKey", "QtyShipped_FBT"]], on="ProductKey", how="left")
        stock["QtyShipped_FBT"] = stock["QtyShipped_FBT"].fillna(0)
    else:
        stock["QtyShipped_WH"] = 0
        stock["QtyShipped_FBT"] = 0

    has_fbt = stock["FBT_Sent"] > 0
    stock["Stock_Warehouse"] = np.where(
        has_fbt,
        stock["Initial_Stock"] - stock["FBT_Sent"] - stock["QtyShipped_WH"],
        stock["Initial_Stock"] - stock["QtyShipped"],
    )
    stock["Stock_FBT"] = np.where(has_fbt, stock["FBT_Sent"] - stock["QtyShipped_FBT"], 0)

    if not pend_agg.empty:
        stock = stock.merge(pend_agg, on="ProductKey", how="left")
    else:
        stock["PedidosPendiente"] = 0
    stock["PedidosPendiente"] = stock["PedidosPendiente"].fillna(0)
    stock["StockConPedidos"] = stock["StockActualizado"] + stock["PedidosPendiente"]

    # Lo vendido y aun sin salir. SIEMPRE con todos los canales, aunque haya
    # un canal seleccionado: es un compromiso contra el almacen fisico, que es
    # uno solo. Filtrarlo por canal haria que StockDisponible saliera alto y
    # la alerta no saltara, que es el error caro.
    pend_env = build_pending_components(decomposed, initial_date)
    if not pend_env.empty:
        pend_env["ProductKey"] = pend_env["ComponentKey"].str.strip().str.lower()
        stock["PendienteDeEnviar"] = stock["ProductKey"].map(
            pend_env.set_index("ProductKey")["PendienteDeEnviar"]).fillna(0)
    else:
        stock["PendienteDeEnviar"] = 0
    stock["PendienteDeEnviar"] = pd.to_numeric(
        stock["PendienteDeEnviar"], errors="coerce").fillna(0).astype(int)
    stock["StockDisponible"] = stock["StockActualizado"] - stock["PendienteDeEnviar"]

    if stock.empty:
        return stock

    products = db.query(Product).filter(Product.store_id == store_id).all()
    cat_map = {p.name.strip().lower(): {
        "Coste": p.price_cost or 0,
        "PRECIO": p.price_sale or 0,
        "UNIDADES POR CAJA": p.units_per_box or 1,
    } for p in products}

    stock["Coste"] = stock["ProductKey"].map(lambda k: cat_map.get(k, {}).get("Coste", 0))
    stock["PRECIO"] = stock["ProductKey"].map(lambda k: cat_map.get(k, {}).get("PRECIO", 0))
    stock["UNIDADES POR CAJA"] = stock["ProductKey"].map(lambda k: cat_map.get(k, {}).get("UNIDADES POR CAJA", 1))
    stock["ValorInventario"] = stock["StockActualizado"] * stock["Coste"]

    # El canal se aplica AQUI y solo aqui: de este punto en adelante todo lo
    # que se calcula son ventas. El stock fisico ya quedo calculado arriba con
    # todos los canales, y asi se queda.
    if decomposed.empty:
        active = decomposed
    else:
        active = decomposed[decomposed["Order_Date"] >= initial_date].copy()
        if "Order Status" in active.columns:
            active = active[~active["Order Status"].astype(str).str.contains("Cancel", case=False, na=False)]
        active = _solo_plataforma(active, platform).copy()

    if not active.empty:
        active["_pk"] = active["ComponentKey"].str.strip().str.lower()

        def sales_in_period(days):
            cutoff = today - timedelta(days=days)
            return active[active["Order_Date"] >= cutoff].groupby("_pk")["ComponentQty"].sum()

        s7  = sales_in_period(7)
        s30 = sales_in_period(30)
        s60 = sales_in_period(60)
        total_sales = active.groupby("_pk")["ComponentQty"].sum()

        stock["Sales_7d"]  = stock["ProductKey"].map(s7).fillna(0)
        stock["Sales_30d"] = stock["ProductKey"].map(s30).fillna(0)
        stock["Sales_60d"] = stock["ProductKey"].map(s60).fillna(0)
        stock["DaysSelectedTotal"] = stock["ProductKey"].map(total_sales).fillna(0)

        # WH/FBT 30d sales split for Days_Cov_WH / Days_Cov_FBT
        if "Is_FBT" in active.columns:
            _a30 = active[active["Order_Date"] >= today - timedelta(days=30)]
            stock["Sales_30d_WH"]  = stock["ProductKey"].map(_a30[~_a30["Is_FBT"]].groupby("_pk")["ComponentQty"].sum()).fillna(0)
            stock["Sales_30d_FBT"] = stock["ProductKey"].map(_a30[_a30["Is_FBT"]].groupby("_pk")["ComponentQty"].sum()).fillna(0)
        else:
            stock["Sales_30d_WH"]  = stock["Sales_30d"]
            stock["Sales_30d_FBT"] = 0
    else:
        for col in ["Sales_7d", "Sales_30d", "Sales_60d", "DaysSelectedTotal", "Sales_30d_WH", "Sales_30d_FBT"]:
            stock[col] = 0

    for col in ["Sales_7d", "Sales_30d", "Sales_60d", "DaysSelectedTotal",
                "Initial_Stock", "QtyShipped", "StockActualizado", "PedidosPendiente",
                "StockConPedidos", "Coste", "PRECIO", "UNIDADES POR CAJA", "ValorInventario"]:
        if col in stock.columns:
            stock[col] = pd.to_numeric(stock[col], errors="coerce").fillna(0)

    stock["AvgVentas30d"]   = (stock["Sales_30d"] / actual_30d).round(2)
    stock["AvgVentas60d"]   = (stock["Sales_60d"] / actual_60d).round(2)
    # SalesInPeriod: ventas totales en el período del slider (coverage_days)
    # Interpolación desde Sales_30d si coverage < 60d, sino usar Sales_60d proporcional
    if coverage_days <= 30:
        stock["SalesInPeriod"] = (stock["Sales_30d"] * coverage_days / 30).round(0).astype(int)
    elif coverage_days <= 60:
        stock["SalesInPeriod"] = (stock["Sales_60d"] * coverage_days / 60).round(0).astype(int)
    else:
        # Para períodos > 60d, extrapolar linealmente desde el ritmo de 60d
        stock["SalesInPeriod"] = (stock["Sales_60d"] * coverage_days / 60).round(0).astype(int)
    stock["WeeklyAvg_30d"]  = (stock["Sales_30d"] / weeks_30d).round(2)
    stock["WeeklyAvg_60d"]  = (stock["Sales_60d"] / weeks_60d).round(2)

    # Days_Coverage: 0 cuando no hay ventas (semánticamente más útil que 999)
    stock["Days_Coverage"] = np.where(
        stock["AvgVentas30d"] > 0,
        (stock["StockActualizado"] / stock["AvgVentas30d"]).round(1),
        0,
    )

    # WH/FBT coverage days
    avg_wh  = (stock["Sales_30d_WH"]  / actual_30d).clip(lower=0)
    avg_fbt = (stock["Sales_30d_FBT"] / actual_30d).clip(lower=0)
    # Patrón pandas seguro: replace 0→NaN, dividir, fillna(-999).
    # (np.divide(where=) NO funciona con pandas Series — internamente redirige
    # a __truediv__ que ignora 'where' → ZeroDivisionError con stores sin ventas.)
    # Cob WH/FBT: 0 cuando no hay ventas en ese canal (no -999)
    days_wh  = (stock["Stock_Warehouse"] / avg_wh.replace(0,  np.nan)).fillna(0)
    days_fbt = (stock["Stock_FBT"]       / avg_fbt.replace(0, np.nan)).fillna(0)
    stock["Days_Cov_WH"]  = np.where(avg_wh  > 0, np.minimum(days_wh,  365), 0)
    stock["Days_Cov_FBT"] = np.where(avg_fbt > 0, np.minimum(days_fbt, 365), 0)
    stock["Days_Cov_WH"]  = stock["Days_Cov_WH"].round(0).astype(int)
    stock["Days_Cov_FBT"] = stock["Days_Cov_FBT"].round(0).astype(int)

    stock["Inv_deseado"]      = (stock["AvgVentas30d"] * coverage_days).round(0)
    stock["Unid_a_comprar"]   = np.maximum(0, stock["Inv_deseado"] - stock["StockActualizado"]).round(0)
    upc = stock["UNIDADES POR CAJA"].replace(0, 1)  # evita división por 0 (1 no cambia el numerador)
    stock["Cajas_a_comprar"]  = np.where(
        stock["UNIDADES POR CAJA"] > 0,
        np.ceil(stock["Unid_a_comprar"] / upc),
        stock["Unid_a_comprar"],
    )
    stock["Importe_a_comprar"] = stock["Unid_a_comprar"] * stock["Coste"]

    stock["SellThroughRate"] = np.where(
        (stock["DaysSelectedTotal"] + stock["StockActualizado"]) > 0,
        (stock["DaysSelectedTotal"] / (stock["DaysSelectedTotal"] + stock["StockActualizado"]) * 100).round(1),
        0,
    )

    total_products = len(stock[stock["Initial_Stock"] > 0])
    low_count = len(stock[(stock["Days_Coverage"] < 7) & (stock["Initial_Stock"] > 0)])
    stock["Ruptura_7d_Pct_Global"] = (low_count / total_products * 100) if total_products > 0 else 0

    return stock
