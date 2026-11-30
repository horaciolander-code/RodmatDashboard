"""El almacen tiene que empaquetar lo mismo que el inventario descuenta.

Si `empaquetado.componentes_de` y `stock_calculator.decompose_orders` dejan
de decir lo mismo, el almacen mete tres frascos donde el sistema resta dos y
el descuadre aparece semanas despues sin rastro de donde salio. Por eso aqui
no se comprueba solo que la funcion nueva haga algo razonable: se compara
caso a caso contra la que mueve el stock de verdad.

La comparacion va con `db=None`, que es como decirle a decompose_orders que
ningun SKU esta en los mapas de Amazon/Walmart. El atajo de ese guardia se
prueba aparte, sobre la funcion pura, porque recrearlo pide base de datos.

    python backend/tests/test_empaquetado.py
"""
import pathlib
import sys

_BACKEND = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(_BACKEND))

import _stubs

_stubs.instalar()

import pandas as pd
from app.services.empaquetado import (clave_de_combo, componentes_de,
                                      id_de_anuncio, sku_limpio,
                                      total_piezas, ya_venia_expandida)
from app.services.stock_calculator import decompose_orders

COMBOS = {
    "AV-FOBM/3": [{"product": "Far Away Original", "product_id": "p1", "units": 1},
                  {"product": "Far Away Bali", "product_id": "p2", "units": 1},
                  {"product": "Far Away Moroccan", "product_id": "p3", "units": 1}],
    "AV-FP/3":   [{"product": "Far Away Original", "product_id": "p1", "units": 3}],
}


def _como_lo_ve_el_stock(clave, nombre, cantidad, plataforma="tiktok"):
    """Lo que decompose_orders saca para una sola linea."""
    df = pd.DataFrame([{
        "SKU_ID_Clean": clave, "Product Name": nombre,
        "Quantity": cantidad, "Platform": plataforma,
    }])
    salida = decompose_orders(df, COMBOS)
    return sorted((r["ComponentKey"], int(r["ComponentQty"]))
                  for _, r in salida.iterrows())


def _como_lo_ve_el_almacen(clave, nombre, cantidad, plataforma="tiktok"):
    piezas = componentes_de(clave, nombre, cantidad, COMBOS, plataforma=plataforma)
    return sorted((p["producto"], int(p["cantidad"])) for p in piezas)


CASOS = [
    ("AV-FOBM/3", "Far Away EDP Set of 3", 1),
    ("AV-FOBM/3", "Far Away EDP Set of 3", 4),
    ("AV-FP/3",   "Far Away Original x3",  2),
    ("AV-IP",     "Avon Imari EDT",        3),
    ("AV-NUEVO",  "Producto sin combo",    1),
    ("1729592630949483413", "", 2),
]


def test_el_almacen_y_el_stock_ven_lo_mismo():
    for clave, nombre, cantidad in CASOS:
        almacen = _como_lo_ve_el_almacen(clave, nombre, cantidad)
        stock = _como_lo_ve_el_stock(clave, nombre, cantidad)
        assert almacen == stock, (
            f"{clave} x{cantidad}: almacen={almacen} stock={stock}")


def test_un_pack_se_multiplica_por_las_unidades_pedidas():
    piezas = componentes_de("AV-FOBM/3", "pack", 4, COMBOS)
    assert sorted(p["cantidad"] for p in piezas) == [4, 4, 4]
    assert all(p["de_combo"] for p in piezas)


def test_tres_iguales_son_una_linea_de_tres_no_tres_lineas():
    """combo_items tiene UNIQUE(combo_id, product_id): N iguales van juntos."""
    piezas = componentes_de("AV-FP/3", "pack de 3", 2, COMBOS)
    assert piezas == [{"producto": "Far Away Original", "cantidad": 6,
                       "de_combo": True}]


def test_lo_que_no_es_combo_sale_tal_cual():
    piezas = componentes_de("AV-IP", "Avon Imari EDT", 2, COMBOS)
    assert piezas == [{"producto": "Avon Imari EDT", "cantidad": 2,
                       "de_combo": False}]


def test_sin_nombre_se_ensena_el_sku_antes_que_un_hueco():
    piezas = componentes_de("AV-X", "", 1, COMBOS)
    assert piezas[0]["producto"] == "AV-X"
    piezas = componentes_de("AV-X", "nan", 1, COMBOS)
    assert piezas[0]["producto"] == "AV-X"


def test_el_seller_sku_manda_y_el_numerico_es_el_respaldo():
    assert sku_limpio("AV-IP", "17295926") == "AV-IP"
    assert sku_limpio("", "17295926") == "17295926"
    assert sku_limpio(None, "17295926") == "17295926"
    assert sku_limpio("nan", "17295926") == "17295926"
    assert sku_limpio(None, None) == ""


def test_en_amazon_un_sku_del_mapa_no_se_vuelve_a_expandir():
    """El doble descuento de AV-BSS/2: el importador ya multiplico."""
    assert ya_venia_expandida("amazon", "AV-BSS/2", {"AV-BSS/2"}) is True
    assert ya_venia_expandida("walmart", "AV-BSS/2", {"AV-BSS/2"}) is True
    piezas = componentes_de("AV-FOBM/3", "pack", 1, COMBOS,
                            plataforma="amazon", skus_de_mapa={"AV-FOBM/3"})
    assert piezas == [{"producto": "pack", "cantidad": 1, "de_combo": False}]


def test_en_tiktok_y_temu_el_combo_se_aplica_siempre():
    """El guardia es solo de Amazon y Walmart; sus parsers son los que expanden."""
    for canal in ("tiktok", "temu", None):
        assert ya_venia_expandida(canal, "AV-FOBM/3", {"AV-FOBM/3"}) is False
        piezas = componentes_de("AV-FOBM/3", "pack", 1, COMBOS, plataforma=canal,
                                skus_de_mapa={"AV-FOBM/3"})
        assert len(piezas) == 3, f"{canal} no desmonto el pack"


def test_una_cantidad_ilegible_no_tumba_la_pagina():
    piezas = componentes_de("AV-IP", "Imari", None, COMBOS)
    assert piezas[0]["cantidad"] == 0


def test_el_total_de_piezas_suma_el_pedido_entero():
    lineas = [componentes_de("AV-FOBM/3", "pack", 2, COMBOS),
              componentes_de("AV-IP", "Imari", 3, COMBOS)]
    assert total_piezas(lineas) == 9


# ── el ID del anuncio manda sobre el seller SKU ─────────────────────────────
#
# AV-BMBW cuelga de DOS anuncios de TikTok: uno son tres frascos y el otro
# son los tres frascos mas tres roll-on. Mientras se descontaba por las
# letras, los dos restaban tres perfumes y los roll-on del pack de seis no
# los quitaba nadie. Son 22 pedidos de produccion.

SEIS = "tiktok:1732481303921464213"
TRES = "tiktok:1732088402749985685"

COMBOS_POR_ANUNCIO = {
    "AV-BMBW": [{"product": "Black Suede", "product_id": "p1", "units": 1},
                {"product": "Mesmerize Blue", "product_id": "p2", "units": 1},
                {"product": "Wild Country", "product_id": "p3", "units": 1}],
    SEIS: [{"product": "Black Suede", "product_id": "p1", "units": 1},
           {"product": "Mesmerize Blue", "product_id": "p2", "units": 1},
           {"product": "Wild Country", "product_id": "p3", "units": 1},
           {"product": "Black Suede roll-on", "product_id": "p4", "units": 1},
           {"product": "Mesmerize Blue roll-on", "product_id": "p5", "units": 1},
           {"product": "Wild Country roll-on", "product_id": "p6", "units": 1}],
    TRES: [{"product": "Black Suede", "product_id": "p1", "units": 1},
           {"product": "Mesmerize Blue", "product_id": "p2", "units": 1},
           {"product": "Wild Country", "product_id": "p3", "units": 1}],
    # El MISMO numero que el anuncio de seis, pero en TEMU. Es otro producto.
    "temu:1732481303921464213": [
        {"product": "Imari roll-on", "product_id": "p9", "units": 12}],
}


def _las_dos_vistas(seller_sku, sku, nombre, cantidad, plataforma="tiktok"):
    """Lo que ve el almacen y lo que ve el stock, para la misma linea."""
    clave = clave_de_combo(seller_sku, sku, COMBOS_POR_ANUNCIO,
                           plataforma=plataforma)
    almacen = sorted((p["producto"], int(p["cantidad"])) for p in componentes_de(
        clave, nombre, cantidad, COMBOS_POR_ANUNCIO, plataforma=plataforma))

    df = pd.DataFrame([{
        "SKU_ID_Clean": sku_limpio(seller_sku, sku), "SKU ID": sku,
        "Product Name": nombre, "Quantity": cantidad, "Platform": plataforma,
    }])
    salida = decompose_orders(df, COMBOS_POR_ANUNCIO)
    stock = sorted((r["ComponentKey"], int(r["ComponentQty"]))
                   for _, r in salida.iterrows())
    return almacen, stock


def test_dos_anuncios_con_el_mismo_seller_sku_descuentan_distinto():
    """El caso de verdad: mismas letras, piezas distintas."""
    seis, _ = _las_dos_vistas("AV-BMBW", "1732481303921464213", "6 PACK", 1)
    tres, _ = _las_dos_vistas("AV-BMBW", "1732088402749985685", "3PACK", 1)
    assert len(seis) == 6, seis
    assert len(tres) == 3, tres
    assert ("Wild Country roll-on", 1) in seis
    assert ("Wild Country roll-on", 1) not in tres


def test_el_almacen_empaqueta_lo_que_el_stock_descuenta_tambien_por_anuncio():
    """Si estos dos se separan, el descuadre no deja rastro."""
    for seller, sku, nombre, cantidad, plat in [
        ("AV-BMBW", "1732481303921464213", "6 PACK", 1, "tiktok"),
        ("AV-BMBW", "1732481303921464213", "6 PACK", 3, "tiktok"),
        ("AV-BMBW", "1732088402749985685", "3PACK", 2, "tiktok"),
        ("AV-BMBW", "9999999999999999999", "sin combo propio", 1, "tiktok"),
        ("AV-BMBW", "1732481303921464213", "en TEMU", 1, "temu"),
    ]:
        almacen, stock = _las_dos_vistas(seller, sku, nombre, cantidad, plat)
        assert almacen == stock, (
            f"{seller}/{sku} x{cantidad} en {plat}: "
            f"almacen={almacen} stock={stock}")


def test_el_mismo_numero_en_dos_plataformas_son_dos_anuncios():
    """Sin el canal delante, el combo de un anuncio de TikTok descontaria en
    una venta de TEMU. Hoy no chocan por longitud, pero eso no es garantia."""
    assert id_de_anuncio("tiktok", "123") != id_de_anuncio("temu", "123")
    en_temu, _ = _las_dos_vistas("AV-BMBW", "1732481303921464213",
                                 "Imari x12", 1, "temu")
    assert en_temu == [("Imari roll-on", 12)]


def test_sin_combo_propio_el_anuncio_cae_al_seller_sku():
    """Los combos por anuncio se dan de alta uno a uno. Hasta que esten
    todos, lo que falte tiene que descontar como siempre."""
    almacen, stock = _las_dos_vistas("AV-BMBW", "9999999999999999999",
                                     "anuncio nuevo", 1)
    assert almacen == stock
    assert len(almacen) == 3


def test_una_linea_sin_sku_de_anuncio_no_revienta():
    for vacio in (None, "", "nan"):
        assert clave_de_combo("AV-BMBW", vacio, COMBOS_POR_ANUNCIO) == "AV-BMBW"



if __name__ == "__main__":
    fallos = 0
    for _n, _f in sorted(globals().items()):
        if _n.startswith("test_") and callable(_f):
            try:
                _f()
                print(f"  OK    {_n}")
            except AssertionError as e:
                fallos += 1
                print(f"  FALLA {_n}: {str(e)[:200]}")
    print("TODO OK" if not fallos else f"{fallos} fallos")
    sys.exit(1 if fallos else 0)
