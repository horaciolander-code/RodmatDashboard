"""Que piezas hay que meter en la caja para una linea de pedido.

Esto tiene que decir EXACTAMENTE lo mismo que el calculo de stock. Si el
almacen empaqueta tres frascos y el inventario descuenta dos, el descuadre
aparece semanas despues y nadie sabe de donde sale. Por eso la regla vive
aqui, en un sitio, y `backend/tests/test_empaquetado.py` compara cada caso
contra `stock_calculator.decompose_orders`, que es quien mueve el stock.

Las dos reglas que no son obvias:

  Manda el ID del anuncio, no las letras. `sales_orders.sku` guarda el
  identificador que da la plataforma: el "SKU ID" de TikTok y el "SKU ID"
  numerico de TEMU. Un seller SKU NO identifica un producto -- AV-BMBW
  cuelga de dos anuncios de TikTok, uno de 3 frascos y otro de 3 frascos +
  3 roll-on, y descontando por las letras los dos restaban tres perfumes.
  Asi que si hay un combo dado de alta para el ID del anuncio, ese gana.
  Solo cuando no lo hay se cae al seller_sku, que es como funciono siempre
  y es lo que mantiene vivo todo el historico.

  En Amazon y Walmart, si el SKU esta en el sku_map de su canal, el
  importador YA multiplico la cantidad al insertar la venta. Aplicar
  ademas el combo descontaria el doble — paso de verdad con AV-BSS/2, que
  restaba 4 frascos por pack en vez de 2.

Modulo puro: sin pandas, sin sqlalchemy, sin red.
"""

CANALES_QUE_EXPANDEN_AL_IMPORTAR = ("amazon", "walmart")


def sku_limpio(seller_sku, sku) -> str:
    """El identificador con el que se busca el combo."""
    for valor in (seller_sku, sku):
        texto = str(valor).strip() if valor is not None else ""
        if texto and texto.lower() != "nan":
            return texto
    return ""


def id_de_anuncio(plataforma, sku) -> str:
    """El ID del anuncio con su canal delante: `tiktok:1732481303921464213`.

    Lleva el canal porque `combos` no tiene columna de plataforma y los dos
    IDs son numeros pelados. Hoy no chocan por longitud -- TikTok manda 19
    digitos y TEMU 15 -- pero "hoy no chocan" es justo la clase de supuesto
    que revienta un inventario sin avisar: un numero que coincidiera haria
    que el combo de un anuncio de TikTok descontara en una venta de TEMU.

    Con el canal delante da igual: el mismo numero en dos sitios son dos
    claves distintas, y el mismo seller SKU puede descontar cosas distintas
    en cada tienda sin que nadie tenga que acordarse de nada.
    """
    anuncio = str(sku).strip() if sku is not None else ""
    if not anuncio or anuncio.lower() == "nan":
        return ""
    canal = str(plataforma or "tiktok").strip().lower() or "tiktok"
    return f"{canal}:{anuncio}"


def clave_de_combo(seller_sku, sku, combos, *, plataforma=None) -> str:
    """Con que buscar el combo de esta linea. El ID del anuncio manda.

    Si hay un combo dado de alta para `canal:id_de_anuncio`, gana ese: es el
    unico dato que distingue dos anuncios distintos con el mismo seller SKU.
    AV-BMBW cuelga de dos anuncios de TikTok, uno de tres frascos y otro de
    tres frascos + tres roll-on; por las letras los dos restaban lo mismo.

    Si no lo hay, se cae al seller_sku. Esa caida es a proposito y no es un
    parche: los combos por anuncio se dan de alta uno a uno, y hasta que
    esten todos, los que falten tienen que descontar como siempre. Lo que ya
    no puede pasar es que las letras ganen cuando el anuncio esta dado de
    alta.
    """
    anuncio = id_de_anuncio(plataforma, sku)
    if anuncio and anuncio in (combos or {}):
        return anuncio
    return sku_limpio(seller_sku, sku)


def ya_venia_expandida(plataforma, clave, skus_de_mapa) -> bool:
    """La cantidad ya la multiplico el importador y no hay que tocarla."""
    canal = str(plataforma or "tiktok").strip().lower()
    if canal not in CANALES_QUE_EXPANDEN_AL_IMPORTAR:
        return False
    return clave in (skus_de_mapa or set())


def componentes_de(clave, nombre_producto, cantidad, combos, *,
                   plataforma=None, skus_de_mapa=None) -> list:
    """Las piezas sueltas de una linea. Devuelve siempre al menos una.

    `combos` es {combo_sku: [{"product", "units"}]}, tal cual lo construye
    stock_calculator._build_combo_dict. La busqueda es por texto exacto,
    igual que alli: cambiar eso aqui descuadraria los dos lados.
    """
    try:
        unidades = int(cantidad)
    except (TypeError, ValueError):
        unidades = 0

    expandida = ya_venia_expandida(plataforma, clave, skus_de_mapa)
    piezas = (combos or {}).get(clave) if not expandida else None

    if not piezas:
        nombre = str(nombre_producto or "").strip()
        if not nombre or nombre.lower() == "nan":
            nombre = clave
        return [{"producto": nombre, "cantidad": unidades, "de_combo": False}]

    return [{"producto": p["product"],
             "cantidad": unidades * int(p["units"]),
             "de_combo": True}
            for p in piezas]


def total_piezas(lineas) -> int:
    """Cuantas unidades sueltas salen del almacen para un pedido entero."""
    return sum(c["cantidad"] for linea in lineas for c in linea)
