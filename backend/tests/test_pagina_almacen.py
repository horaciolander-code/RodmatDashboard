"""La pagina del almacen se pinta entera, con Streamlit y la API falseados.

Una pagina de Streamlit no se rompe al importarla: se rompe al pintarla, con
un f-string mal cerrado, una clave que no existe o una division por cero
cuando el pedido viene vacio. Y eso no se ve hasta que alguien abre la
pestana en produccion.

Aqui se sustituyen `streamlit` y `api_client` por dobles que guardan lo que
se les pide, y se recorre la pagina con pedidos de verdad: uno normal, uno
con un pack, uno vacio, uno que no existe. Si algo revienta, revienta aqui.

    python backend/tests/test_pagina_almacen.py
"""
import datetime as _dt
import json
import pathlib
import sys
import types

_RAIZ = pathlib.Path(__file__).resolve().parents[2]
# `dashboard` va al FINAL de sys.path, no al principio. Al principio,
# `import app` resuelve a `dashboard/app.py` en vez del paquete
# `backend/app`, y como sys.path dura toda la sesion de pytest eso
# tumba los tests que corren despues. Paso el 27-oct-2026: el PR #38
# anadio `backend/app/__init__.py` y 13 tests ajenos se cayeron con
# `ModuleNotFoundError: No module named 'plotly'`, importando la pagina
# del dashboard sin querer.
sys.path.append(str(_RAIZ / "dashboard"))


# ── dobles de streamlit y api_client ────────────────────────────────────────

class _Hueco:
    """Vale como columna, como pestana y como contenedor."""

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False


class _Estado(dict):
    """session_state con la regla de Streamlit que nos mordio.

    Una vez pintado el widget con clave K, `st.session_state[K] = ...` revienta
    con StreamlitWidgetAlreadyInstantiatedError. Solo vale antes de pintarlo, o
    desde un callback de on_click/on_change, que corre al principio de la pasada
    siguiente. Sin esta regla aqui el doble se tragaba lo que produccion
    rechazaba: paso el 27-oct-2026 con el boton de las ordenes parecidas.
    """

    def __init__(self):
        super().__init__()
        self.pintados = set()
        self.en_callback = False

    def __setitem__(self, clave, valor):
        if clave in self.pintados and not self.en_callback:
            raise AssertionError(
                f"se escribe st.session_state[{clave!r}] con su widget ya "
                "pintado. Streamlit lanza StreamlitWidgetAlreadyInstantiated"
                "Error: hazlo desde on_click/on_change.")
        super().__setitem__(clave, valor)


class _Cache:
    """Imita `st.cache_data`: decora, pero no cachea.

    A proposito. Lo que los tests comprueban es que la pagina pide los datos
    y los pinta; que la cache de Streamlit cachee es cosa de Streamlit. Si
    aqui se cacheara, un test se comeria la llamada que el siguiente espera.

    Lleva `clear` porque la pagina lo llama en dos sitios: al subir un
    fichero (lo de dentro ya no vale) y cuando la API falla (para no dejar
    el fallo pegado). Y las funciones decoradas tambien, por lo segundo.
    """

    def __init__(self):
        self.limpiezas = 0

    def __call__(self, func=None, **k):
        def envuelve(f):
            f.clear = lambda: None
            return f
        return envuelve if func is None else envuelve(func)

    def clear(self):
        self.limpiezas += 1


class _StreamlitFalso(types.ModuleType):
    def __init__(self):
        super().__init__("streamlit")
        self.session_state = _Estado()
        self.pintado = []
        self.respuestas = {}
        self.pulsados = set()
        self.recargo = False
        self.cache_data = _Cache()

    # lo que escribe
    def markdown(self, texto="", **k):
        self.pintado.append(str(texto))

    caption = write = markdown

    def info(self, t="", **k):
        self.pintado.append(f"INFO:{t}")

    def warning(self, t="", **k):
        self.pintado.append(f"AVISO:{t}")

    def error(self, t="", **k):
        self.pintado.append(f"ERROR:{t}")

    def success(self, t="", **k):
        self.pintado.append(f"OK:{t}")

    def progress(self, v, text=None, **k):
        self.pintado.append(f"PROGRESO:{v}:{text}")

    def dataframe(self, df, **k):
        self.pintado.append(f"TABLA:{len(df)}")

    # maquetacion
    def tabs(self, nombres):
        return [_Hueco() for _ in nombres]

    def columns(self, spec, **k):
        n = spec if isinstance(spec, int) else len(spec)
        return [_Hueco() for _ in range(n)]

    def container(self, **k):
        return _Hueco()

    def expander(self, label="", **k):
        self.pintado.append(f"PLEGABLE:{label}")
        return _Hueco()

    def spinner(self, texto="", **k):
        return _Hueco()

    def fragment(self, func=None, **k):
        """`st.fragment`: aqui corre en linea, como el resto de la pagina.

        El fragmento sirve para que Streamlit repinte SOLO la ficha cuando
        se marca una casilla. Eso no se puede imitar sin un navegador, y
        tampoco hace falta: lo que importa es que la ficha siga pintando lo
        mismo, y eso si se comprueba.
        """
        return func if func is not None else (lambda f: f)

    # entradas: devuelven lo que diga el test
    def _apunta(self, key, valor=None):
        """El widget queda pintado y deja su valor en session_state.

        Lo deja por la puerta de atras (`dict.__setitem__`) porque el guardia
        de _Estado es para el codigo de la pagina, no para el propio widget.
        """
        if key is None:
            return
        self.session_state.pintados.add(key)
        dict.__setitem__(self.session_state, key, valor)

    def text_input(self, label, key=None, **k):
        valor = self.respuestas.get(key, "")
        self._apunta(key, valor)
        # Deja rastro para poder comprobar DONDE queda la caja en la pagina:
        # el almacen se quejaba de tener que bajar para llegar a ella.
        self.pintado.append(f"CAJA:{key}")
        return valor

    def file_uploader(self, label, key=None, **k):
        valor = self.respuestas.get(key)
        self._apunta(key, valor)
        return valor

    def selectbox(self, label, opciones, key=None, **k):
        valor = (list(opciones) or [None])[0]
        self._apunta(key, valor)
        return valor

    def checkbox(self, label, key=None, **k):
        valor = bool(self.session_state.get(key))
        self._apunta(key, valor)
        return valor

    def button(self, label, key=None, on_click=None, args=(), kwargs=None, **k):
        """True si el test dijo que se pulsa esta tecla.

        Si lleva on_click lo ejecuta como Streamlit: al principio de la pasada,
        antes de pintar ningun widget. De ahi `en_callback`.

        Deja rastro con su etiqueta para poder comprobar que un boton NO se
        pinta: un clic que no decide nada es tiempo del almacen.
        """
        self.pintado.append(f"BOTON:{label}")
        self._apunta(key, False)
        if key not in self.pulsados:
            return False
        if on_click is not None:
            self.session_state.en_callback = True
            try:
                on_click(*args, **(kwargs or {}))
            finally:
                self.session_state.en_callback = False
        return True

    def rerun(self):
        self.recargo = True

    def __getattr__(self, nombre):
        raise AssertionError(
            f"la pagina usa st.{nombre}, que este doble no imita todavia")


_st = _StreamlitFalso()
sys.modules["streamlit"] = _st

_api = types.ModuleType("api_client")
_api.respuestas = {}


def _api_get(ruta, **k):
    _api.llamadas.append(ruta)
    return _api.respuestas.get(ruta)


def _api_post(ruta, json_data=None, files=None, **k):
    _api.subidas.append((ruta, files))
    return _api.respuestas.get(f"POST {ruta}")


_api.llamadas = []
_api.subidas = []
_api.api_get = _api_get
_api.api_post = _api_post
sys.modules["api_client"] = _api

import catalogo_fotos as cat  # noqa: E402  (despues de instalar los dobles)
import pagina_almacen as pag  # noqa: E402
import subir_pedidos as sub  # noqa: E402


# ── pedidos de prueba ───────────────────────────────────────────────────────

ANUNCIO = next(iter(cat.cargar().por_id.values()))

PEDIDO_CON_PACK = {
    "orden": "577639922332832484", "encontrada": True, "plataforma": "tiktok",
    "fecha": "2026-10-26T14:03:00", "estado": "Awaiting shipment",
    "total_piezas": 5,
    "lineas": [
        {"seller_sku": "AV-FOBM/3", "sku_plataforma": "1729592630949483413",
         "product_id": None, "producto": ANUNCIO["nombre"], "cantidad": 1,
         "plataforma": "tiktok", "estado": "Awaiting shipment",
         "es_combo": True,
         "componentes": [
             {"producto": "Avon Far Away Eau de Parfume",
              "sku": "Avon Far Away Eau de Parfume",
              "cantidad": 1,
              "anuncios": [{"sku": "AV-FA", "unidades": 1}]},
             {"producto": "Far Away Bali EDP", "sku": "Far Away Bali EDP",
              "cantidad": 1,
              "anuncios": [{"sku": "AV-FB", "unidades": 1}]},
             {"producto": "Producto que no esta en el catalogo",
              "sku": None, "cantidad": 1, "anuncios": []},
         ]},
        {"seller_sku": "AV-IP", "sku_plataforma": "1729592630949483499",
         "product_id": None, "producto": "Avon Imari Pefume EDT Spray for her",
         "cantidad": 2, "plataforma": "tiktok", "estado": "Awaiting shipment",
         "es_combo": False,
         "componentes": [{"producto": "Avon Imari EDT", "sku": "Avon Imari EDT",
                          "cantidad": 2,
                          "anuncios": [{"sku": "AV-IP", "unidades": 1}]}]},
    ],
}

PEDIDO_VACIO = {"orden": "111111111", "encontrada": True, "plataforma": "temu",
                "fecha": None, "estado": None, "total_piezas": 0, "lineas": []}

NO_ENCONTRADO = {"orden": "999999", "encontrada": False, "lineas": [],
                 "total_piezas": 0,
                 "parecidas": ["577639922332832484", "577639922332832485"]}

SIN_PARECIDAS = {"orden": "999999", "encontrada": False, "lineas": [],
                 "total_piezas": 0, "parecidas": []}

# El formato nuevo: cada parecida con su fecha y su canal. El de arriba
# (numeros pelados) es el viejo, y se deja a proposito para comprobar que la
# pagina lo aguanta mientras los dos servicios de Railway se despliegan.
_HOY = _dt.datetime.now()
PARECIDAS_CON_FECHA = {
    "orden": "353365", "encontrada": False, "lineas": [], "total_piezas": 0,
    "parecidas": [
        {"orden": "PO-211-06087367967353365",
         "fecha": (_HOY - _dt.timedelta(days=2)).isoformat(), "plataforma": "temu"},
        {"orden": "PO-211-11584896287353365",
         "fecha": (_HOY - _dt.timedelta(days=400)).isoformat(), "plataforma": "temu"},
    ]}

# Una sola parecida: el caso de un numero de orden de Temu tecleado por la
# cola. El almacen se quejo de que el boton "Abrir esta orden" era un clic
# de mas cuando no habia nada que elegir.
UNA_PARECIDA = {
    "orden": "3192712", "encontrada": False, "lineas": [], "total_piezas": 0,
    "parecidas": [
        {"orden": "PO-211-20015663043192712",
         "fecha": (_HOY - _dt.timedelta(days=0)).isoformat(),
         "plataforma": "temu"},
    ]}

PEDIDO_VIEJO = dict(PEDIDO_CON_PACK,
                    fecha=(_HOY - _dt.timedelta(days=95)).isoformat())
PEDIDO_DE_HOY = dict(PEDIDO_CON_PACK, fecha=_HOY.isoformat())

EXISTENCIAS = [
    {"producto": "Avon Far Away Eau de Parfume", "en_almacen": 120,
     "en_fbt": 30, "total": 150, "pendiente_de_enviar": 4, "disponible": 146},
    {"producto": "Avon Imari Pefume EDT", "en_almacen": -73, "en_fbt": 0,
     "total": -73, "pendiente_de_enviar": 2, "disponible": -75},
]


def _pintar(orden_escrita="", datos=None, existencias=None, pulsa=None,
            csv=None, respuesta_subida=None, csv_temu=None,
            respuesta_temu=None, otras_ordenes=None):
    _st.pintado.clear()
    _st.session_state.pintados.clear()
    _st.pulsados = {pulsa} if pulsa else set()
    _st.respuestas = {"_alm_orden": orden_escrita, "_alm_busca_stock": "",
                      "_alm_busca_prod": "", "_alm_csv": csv,
                      "_alm_csv_temu": csv_temu}
    _api.respuestas = {}
    _api.llamadas = []
    _api.subidas = []
    if datos is not None:
        _api.respuestas[f"/almacen/orden/{orden_escrita}"] = datos
    for numero, cuerpo in (otras_ordenes or {}).items():
        _api.respuestas[f"/almacen/orden/{numero}"] = cuerpo
    if existencias is not None:
        _api.respuestas["/almacen/resumen"] = existencias
    if respuesta_subida is not None:
        _api.respuestas["POST /import/orders"] = respuesta_subida
    if respuesta_temu is not None:
        _api.respuestas["POST /import/temu-orders"] = respuesta_temu
    pag.page_almacen()
    # Los tests escriben claves fuera de la pasada: al salir, ninguna
    # cuenta como widget ya pintado.
    _st.session_state.pintados.clear()
    return "\n".join(_st.pintado)


# ── que la pagina no se cae ─────────────────────────────────────────────────

def test_un_pedido_con_pack_se_pinta_entero():
    salida = _pintar("577639922332832484", PEDIDO_CON_PACK, EXISTENCIAS)
    assert "577639922332832484" in salida
    assert "AV-FOBM/3" in salida
    assert "pack" in salida
    for pieza in ("Avon Far Away Eau de Parfume", "Far Away Bali EDP"):
        assert pieza in salida, f"falta la pieza {pieza}"


def test_el_pack_se_ve_desmontado_en_piezas():
    """Es el punto de la pagina: el almacen no empaqueta un SKU, empaqueta
    frascos. Un pack de tres tiene que salir como tres lineas."""
    salida = _pintar("577639922332832484", PEDIDO_CON_PACK)
    assert salida.count('class="alm-pieza"') == 4, (
        "tres piezas del pack mas la linea suelta")


def test_la_cuenta_de_piezas_sale_en_la_cinta():
    salida = _pintar("577639922332832484", PEDIDO_CON_PACK)
    assert "Piezas a meter" in salida
    assert "PROGRESO:0.0:0 de 5 piezas" in salida


def test_marcar_una_pieza_mueve_la_barra():
    _st.session_state.clear()
    _st.session_state["_alm_ok_577639922332832484_1_0"] = True
    salida = _pintar("577639922332832484", PEDIDO_CON_PACK)
    assert "2 de 5 piezas" in salida, "la pieza marcada vale 2 unidades"
    _st.session_state.clear()


def test_un_pedido_sin_lineas_no_divide_por_cero():
    salida = _pintar("111111111", PEDIDO_VACIO)
    assert "PROGRESO" not in salida


def test_una_orden_que_no_existe_ofrece_las_parecidas():
    salida = _pintar("999999", NO_ENCONTRADO)
    assert "2 que se parecen" in salida


def test_una_sola_parecida_se_abre_sola_sin_tocar_el_boton():
    """El clic no decidia nada: solo habia una a la que ir.

    Lo pidio el almacen el 30-nov-2026. Tiene que salir la ficha del pedido
    —con sus piezas— sin pulsar nada, y sin que aparezca el boton.
    """
    salida = _pintar("3192712", UNA_PARECIDA,
                     otras_ordenes={"PO-211-20015663043192712": PEDIDO_CON_PACK})
    assert "BOTON:Abrir esta orden" not in salida
    assert "PROGRESO" in salida, "no se ha pintado la ficha del pedido"


def test_la_que_se_abre_sola_dice_cual_es_y_de_cuando():
    """Se enseña una orden que NO es la que se tecleo: hay que decirlo."""
    salida = _pintar("3192712", UNA_PARECIDA,
                     otras_ordenes={"PO-211-20015663043192712": PEDIDO_CON_PACK})
    assert "AVISO:" in salida
    assert "3192712" in salida
    assert "PO-211-20015663043192712" in salida
    assert "TEMU" in salida


def test_con_varias_parecidas_se_sigue_eligiendo():
    """Cuando hay que elegir, el boton tiene que seguir estando."""
    salida = _pintar("999999", NO_ENCONTRADO)
    assert "BOTON:Abrir esta orden" in salida


def test_si_la_unica_parecida_se_ha_borrado_se_dice_en_vez_de_callar():
    salida = _pintar("3192712", UNA_PARECIDA,
                     otras_ordenes={"PO-211-20015663043192712": SIN_PARECIDAS})
    assert "ERROR:" in salida
    assert "ya no esta" in salida


def test_sin_parecidas_se_dice_claro_y_no_se_ofrece_nada():
    salida = _pintar("999999", SIN_PARECIDAS)
    assert "ERROR:" in salida
    assert "se parecen" not in salida


def test_sin_escribir_nada_no_se_llama_a_la_api():
    salida = _pintar("")
    assert "INFO:" in salida


def test_con_menos_de_seis_digitos_avisa_antes_de_preguntar():
    salida = _pintar("123")
    assert "AVISO:" in salida
    assert "6 digitos" in salida


def test_si_la_api_falla_la_pagina_no_revienta():
    """api_get devuelve None cuando hay un 500 o se cae la red."""
    salida = _pintar("577639922332832484", None)
    assert isinstance(salida, str)


# ── fotos: ninguna dudosa, y los huecos explicados ─────────────────────────

def test_un_sku_de_dos_anuncios_pinta_aviso_y_no_foto():
    """El caso que hay que proteger: la foto equivocada en vez del aviso."""
    real = cat.cargar()
    chocan = [s for s, v in real.por_sku.items() if len(v) > 1]
    assert chocan, "el catalogo ya no tiene SKU con dos anuncios"
    pedido = {
        "orden": "123456789", "encontrada": True, "plataforma": "tiktok",
        "fecha": None, "estado": None, "total_piezas": 1,
        "lineas": [{"seller_sku": chocan[0], "sku_plataforma": "1",
                    "product_id": None, "producto": "titulo que no existe",
                    "cantidad": 1, "plataforma": "tiktok", "estado": None,
                    "es_combo": False,
                    "componentes": [{"producto": "titulo que no existe",
                                     "sku": chocan[0], "cantidad": 1}]}],
    }
    salida = _pintar("123456789", pedido)
    assert "Comprueba" in salida
    assert "data:image/jpeg;base64" not in salida, (
        "esta pintando una foto que no sabe si es la correcta")


def test_cuando_la_identificacion_es_segura_si_hay_foto():
    pedido = {
        "orden": "123456789", "encontrada": True, "plataforma": "tiktok",
        "fecha": None, "estado": None, "total_piezas": 1,
        "lineas": [{"seller_sku": ANUNCIO["sku"], "sku_plataforma": "1",
                    "product_id": ANUNCIO["product_id"],
                    "producto": ANUNCIO["nombre"], "cantidad": 1,
                    "plataforma": "tiktok", "estado": None, "es_combo": False,
                    "componentes": [{"producto": ANUNCIO["nombre"],
                                     "sku": ANUNCIO["sku"], "cantidad": 1}]}],
    }
    salida = _pintar("123456789", pedido)
    assert "data:image/jpeg;base64" in salida


# ── existencias ────────────────────────────────────────────────────────────

def test_las_existencias_avisan_de_los_negativos():
    salida = _pintar("", existencias=EXISTENCIAS)
    assert "en negativo" in salida
    assert "TABLA:2" in salida


def test_sin_existencias_no_se_pinta_una_tabla_vacia():
    salida = _pintar("", existencias=[])
    assert "TABLA" not in salida


def test_las_existencias_no_traen_ninguna_columna_de_dinero():
    """Doble cinturon: el backend no lo manda, y aqui tampoco se pinta."""
    salida = _pintar("", existencias=EXISTENCIAS).lower()
    for palabra in ("coste", "precio", "valor", "importe", "margen"):
        assert palabra not in salida, f"la pagina del almacen pinta «{palabra}»"


def test_un_pedido_viejo_sin_el_campo_anuncios_no_revienta():
    """Mientras se despliega, el backend puede no mandar todavia el campo."""
    sin_campo = json.loads(json.dumps(PEDIDO_CON_PACK))
    for linea in sin_campo["lineas"]:
        for pieza in linea["componentes"]:
            pieza.pop("anuncios", None)
    salida = _pintar("577639922332832484", sin_campo)
    assert "alm-pieza" in salida

def test_ningun_test_pone_dashboard_al_principio_del_sys_path():
    """Guardia de la contaminacion que tumbo 13 tests ajenos.

    `sys.path` dura toda la sesion de pytest. Si un fichero de test mete
    `dashboard` al PRINCIPIO, `import app` deja de resolver al paquete
    `backend/app` y pasa a cargar `dashboard/app.py`, que arrastra plotly y
    streamlit. El sintoma aparece en OTRO fichero, el que corra despues, asi
    que es muy caro de diagnosticar. Al final de sys.path no molesta a nadie.
    """
    culpables = []
    for fichero in sorted((_RAIZ / "backend" / "tests").glob("test_*.py")):
        for numero, linea in enumerate(
                fichero.read_text(encoding="utf-8").splitlines(), 1):
            limpia = linea.strip()
            # Solo llamadas de verdad: la linea tiene que EMPEZAR por la
            # llamada. Asi no se señala a si mismo el texto de este aviso.
            if limpia.startswith("sys.path.insert") and "dashboard" in limpia:
                culpables.append(f"{fichero.name}:{numero}")
    assert not culpables, (
        "usa sys.path.append para dashboard, no insert(0): "
        + ", ".join(culpables))

# ── avisar de un pedido viejo, y distinguir las parecidas ──────────────────
#
# Medido en produccion el 27-oct-2026: 26.397 de los 28.119 pedidos de la
# tienda tienen mas de un mes, y 41 de cada 150 colas de seis digitos apuntan
# a mas de un pedido. Quien escribe seis digitos y acierta de casualidad, lo
# normal es que acierte en uno viejo.

def test_un_pedido_de_hace_meses_avisa():
    salida = _pintar("577639922332832484", PEDIDO_VIEJO)
    assert "Este pedido es de hace 95 dias" in salida


def test_un_pedido_de_hoy_no_avisa():
    salida = _pintar("577639922332832484", PEDIDO_DE_HOY)
    assert "Este pedido es de hace" not in salida


def test_sin_fecha_no_se_inventa_el_aviso():
    sin_fecha = dict(PEDIDO_CON_PACK, fecha=None)
    salida = _pintar("577639922332832484", sin_fecha)
    assert "Este pedido es de hace" not in salida


def test_una_fecha_ilegible_no_tumba_la_pagina():
    rota = dict(PEDIDO_CON_PACK, fecha="ayer por la tarde")
    salida = _pintar("577639922332832484", rota)
    assert "alm-pieza" in salida


def test_las_parecidas_se_ofrecen_con_su_fecha():
    salida = _pintar("353365", PARECIDAS_CON_FECHA)
    assert "2 que se parecen" in salida
    assert "mas reciente a la mas antigua" in salida


def test_la_parecida_vieja_avisa_de_su_edad_en_la_propia_opcion():
    etiqueta = pag._etiqueta_de_parecida(
        PARECIDAS_CON_FECHA["parecidas"][1])
    assert "hace 400 dias" in etiqueta
    assert "TEMU" in etiqueta


def test_la_parecida_reciente_no_lleva_la_coletilla_de_vieja():
    etiqueta = pag._etiqueta_de_parecida(PARECIDAS_CON_FECHA["parecidas"][0])
    assert "hace" not in etiqueta


def test_la_lista_vieja_de_numeros_pelados_sigue_funcionando():
    """Backend y dashboard son servicios distintos: uno puede ir por delante."""
    salida = _pintar("999999", NO_ENCONTRADO)
    assert "2 que se parecen" in salida


def test_el_numero_elegido_es_el_de_la_orden_no_la_etiqueta():
    """La etiqueta lleva fecha y canal; lo que se abre tiene que ser el numero."""
    etiqueta = pag._etiqueta_de_parecida(PARECIDAS_CON_FECHA["parecidas"][0])
    assert etiqueta.startswith("PO-211-06087367967353365")


def test_dias_desde_aguanta_zona_horaria():
    con_zona = (_dt.datetime.now() - _dt.timedelta(days=5)).isoformat() + "Z"
    assert pag._dias_desde(con_zona) in (4, 5)

# ── contador diario ────────────────────────────────────────────────────────

CONTADOR = [
    {"dia": "2026-10-27", "total": 12,
     "canales": {"tiktok": 8, "temu": 3, "amazon": 1}},
    {"dia": "2026-10-26", "total": 31, "canales": {"tiktok": 31}},
    {"dia": "2026-10-25", "total": 0, "canales": {}},
]


def _pintar_con_contador(contador):
    _st.pintado.clear()
    _st.session_state.pintados.clear()
    _st.pulsados = set()
    _st.respuestas = {"_alm_orden": "", "_alm_busca_stock": "",
                      "_alm_busca_prod": ""}
    _api.respuestas = {"/almacen/contador": contador}
    pag.page_almacen()
    # Los tests escriben claves fuera de la pasada: al salir, ninguna
    # cuenta como widget ya pintado.
    _st.session_state.pintados.clear()
    return "\n".join(_st.pintado)


def test_el_contador_ensena_el_total_de_hoy_y_los_canales():
    salida = _pintar_con_contador(CONTADOR)
    assert "Ordenes revisadas hoy" in salida
    assert ">12<" in salida
    for canal, cuantas in (("tiktok", 8), ("temu", 3), ("amazon", 1)):
        assert canal in salida, f"falta el canal {canal}"
        assert f">{cuantas}<" in salida


def test_el_contador_ensena_los_dias_anteriores():
    salida = _pintar_con_contador(CONTADOR)
    assert "Dias anteriores" in salida
    assert "26/10 31" in salida


def test_sin_contador_la_pagina_sigue_funcionando():
    """Un contador es apoyo: que falte no puede estorbar al que empaqueta."""
    salida = _pintar_con_contador(None)
    assert "Ordenes revisadas hoy" not in salida
    assert "Empaquetado" in salida


def test_un_dia_sin_ninguna_orden_no_revienta():
    salida = _pintar_con_contador([{"dia": "2026-10-27", "total": 0,
                                    "canales": {}}])
    assert "Ordenes revisadas hoy" in salida
    assert ">0<" in salida


def test_el_contador_no_ensena_dinero():
    salida = _pintar_con_contador(CONTADOR).lower()
    for palabra in ("coste", "precio", "valor", "importe", "margen"):
        assert palabra not in salida

# ── las piezas NO llevan foto, y es a proposito ───────────────────────────
#
# La llevaron hasta el 27-oct-2026 y fue un error. Una pieza es un producto
# del maestro; de muchos solo existe la foto del set en que se venden, asi
# que el 37% de las piezas (3.301 de 8.919 en 90 dias) ensenaba una cantidad
# distinta de la que habia que meter. Una crema que va sola con la foto de
# dos es un paquete mal montado.

def test_cada_linea_tiene_UNA_foto_y_las_piezas_ninguna():
    """La foto buena es la del anuncio: es la foto de lo que se vendio."""
    salida = _pintar("577639922332832484", PEDIDO_CON_PACK)
    fotos = salida.count("data:image/jpeg;base64")
    lineas = len(PEDIDO_CON_PACK["lineas"])
    assert fotos == lineas, (
        f"{fotos} fotos para {lineas} lineas: alguna pieza ha recuperado la suya")


def test_la_foto_grande_del_anuncio_sigue_estando():
    salida = _pintar("577639922332832484", PEDIDO_CON_PACK)
    assert "data:image/jpeg;base64" in salida


def test_las_piezas_siguen_con_su_nombre_y_su_cantidad():
    """Quitar la foto no puede quitar lo que hace falta para contar."""
    salida = _pintar("577639922332832484", PEDIDO_CON_PACK)
    for pieza in ("Avon Far Away Eau de Parfume", "Far Away Bali EDP",
                  "Producto que no esta en el catalogo"):
        assert pieza in salida
    assert salida.count('class="alm-x"') == 4


def test_una_pieza_con_nombre_de_anuncio_tampoco_pinta_foto():
    """La guardia de verdad: que no se cuele una foto por la puerta de atras.

    Si manana alguien pasa por el nombre de la pieza un titulo que SI esta
    en el catalogo, no puede aparecer una miniatura.
    """
    titulo_real = ANUNCIO["nombre"]
    pedido = {
        "orden": "123456789", "encontrada": True, "plataforma": "tiktok",
        "fecha": None, "estado": None, "total_piezas": 1,
        "lineas": [{"seller_sku": "NO-EXISTE", "sku_plataforma": "1",
                    "product_id": None, "producto": "titulo que no existe",
                    "cantidad": 1, "plataforma": "tiktok", "estado": None,
                    "es_combo": True,
                    "componentes": [{"producto": titulo_real,
                                     "sku": titulo_real, "cantidad": 1}]}],
    }
    salida = _pintar("123456789", pedido)
    assert titulo_real in salida, "la pieza tiene que verse"
    assert "data:image/jpeg;base64" not in salida, (
        "una pieza ha pintado foto: la linea no la tiene, asi que sobra")


# ── los botones: el fallo que llego a produccion ───────────────────────────

def test_abrir_una_parecida_lleva_el_numero_a_la_caja():
    """El 27-oct-2026 esto reventaba en produccion nada mas pulsarlo.

    El numero se escribia en `_alm_orden`, que es la clave de la caja de
    busqueda ya pintada, y Streamlit lo prohibe. Ahora va por on_click. Si
    alguien lo devuelve al cuerpo del `if`, el doble lo caza aqui.
    """
    _st.session_state.clear()
    _pintar("353365", PARECIDAS_CON_FECHA, pulsa="_alm_abrir")
    assert _st.session_state.get("_alm_orden") == "PO-211-06087367967353365", (
        "tiene que quedarse la primera, que es la mas reciente")
    _st.session_state.clear()


def test_limpiar_marcas_desmarca_las_casillas_del_pedido():
    _st.session_state.clear()
    _st.session_state["_alm_ok_577639922332832484_1_0"] = True
    _st.session_state["_alm_ok_otro_pedido_0_0"] = True
    _pintar("577639922332832484", PEDIDO_CON_PACK,
            pulsa="_alm_limpiar_577639922332832484")
    assert "_alm_ok_577639922332832484_1_0" not in _st.session_state
    assert "_alm_ok_otro_pedido_0_0" in _st.session_state, (
        "solo se limpian las de este pedido")
    _st.session_state.clear()


def test_ningun_boton_escribe_la_clave_de_un_widget_fuera_del_callback():
    """El guardia de la clase entera, no solo de estos dos botones.

    Recorre la pagina pulsando cada boton que haya, uno por uno. Si alguno
    toca `st.session_state` de un widget ya pintado, _Estado lo lanza.
    """
    _st.session_state.clear()
    for clave in ("_alm_abrir", "_alm_limpiar_577639922332832484"):
        _pintar("577639922332832484", PEDIDO_CON_PACK, pulsa=clave)
        _pintar("353365", PARECIDAS_CON_FECHA, pulsa=clave)
    _st.session_state.clear()


# ── la caja de subir el CSV y el sitio de la caja del numero ───────────────

# Las cabeceras ENTERAS de los dos exports de verdad, copiadas tal cual el
# 30-nov-2026. Son lo unico que mira el portero de subir_pedidos.
#
# Enteras a proposito. La de Temu estuvo escrita a mano y recortada, y lo que
# se le habia caido era justo "order status" -- una columna que Temu TAMBIEN
# trae y que el portero usaba como huella de TikTok. Con la cabecera de
# mentira el test pasaba; con el fichero de verdad el almacen no podia subir
# sus pedidos de Temu. Una cabecera inventada solo prueba lo que uno ya cree.
#
# "Product Name" y "product name" son la misma en minusculas, por eso
# ninguna de las dos huellas la usa.
CABECERA_TIKTOK = (
    b"Order ID,Order Status,Order Substatus,Cancelation/Return "
    b"Type,Normal or Pre-order,SKU ID,Seller SKU,Product ID,Product "
    b"Name,Variation,\" Virtual Bundle Seller SKU\",Quantity,Sku "
    b"Quantity of return,SKU Unit Original Price,SKU Subtotal Before"
    b" Discount,SKU Platform Discount,SKU Seller Discount,SKU "
    b"Subtotal After Discount,Shipping Fee After Discount,Original "
    b"Shipping Fee,Shipping Fee Seller Discount,Co-Funded Shipping "
    b"Fee Discount,Shipping Fee Platform Discount,Payment platform "
    b"discount,Retail Delivery Fee,Taxes,Order Amount,Order Refund "
    b"Amount,Created Time,Paid Time,RTS Time,Shipped Time,Delivered "
    b"Time,Cancelled Time,Cancel By,Cancel Reason,Fulfillment "
    b"Type,Warehouse Name,Tracking ID,Delivery Option Type,Delivery "
    b"Option,Shipping Provider Name,Buyer Message,Buyer "
    b"Nickname,Buyer Username,Recipient,Phone "
    b"#,Country,State,City,Zipcode,Address Line 1,Address Line "
    b"2,Delivery Instruction,Payment Method,Weight(kg),Product "
    b"Category,Package ID,Seller Note,Shipping Information,Combined "
    b"Listing,Order Channel,Creator Handle"
)
CABECERA_TEMU = (
    b"Order ID,order status,Fulfillment mode,Logistics service "
    b"suggestion,Order item ID,order item status,Logistics "
    b"status,product name by customer order,product "
    b"name,variation,product type,contribution sku,SKU ID,quantity "
    b"purchased,quantity to ship,quantity shipped,quantity "
    b"canceled,recipient name,recipient first name,recipient last "
    b"name,recipient phone number,ship address 1,ship address 2,ship"
    b" address 3,district,ship city,ship state,ship postal code "
    b"(Must be shipped to the following zip code.),ship "
    b"country,purchase date,latest shipping time,latest delivery "
    b"time,iPhone serial number,virtual email,activity goods base "
    b"price,goods base price,tracking number,carrier,order "
    b"settlement status,keep proof of shipment before "
    b"delivery,Shipping template,Shipping address"
)


class _FicheroFalso:
    """Lo que devuelve st.file_uploader: un nombre y unos bytes."""

    def __init__(self, nombre="All order-2026-11-06.csv", datos=None):
        self.name = nombre
        self._datos = datos if datos is not None else CABECERA_TIKTOK

    def getvalue(self):
        return self._datos


SUBIDA_OK = {"total_rows": 17221, "inserted": 31, "updated": 146,
             "unchanged": 17044, "errors": 0}


def test_la_caja_de_subir_esta_en_la_pagina_y_plegada():
    """Plegada: quien entra a empaquetar no tiene que sortearla."""
    salida = _pintar("")
    assert "PLEGABLE:" in salida
    assert "subir el CSV de TikTok" in salida


def test_la_caja_del_numero_va_antes_del_contador():
    """La queja del almacen: habia que bajar la pagina para escribir.

    El contador y la explicacion ocupaban la primera pantalla y la caja
    quedaba debajo. Ahora la caja es lo primero despues del plegable.
    """
    _pintar("")
    orden = _st.pintado
    caja = orden.index("CAJA:_alm_orden")
    contador = [i for i, t in enumerate(orden) if "Ordenes revisadas hoy" in t]
    explicacion = [i for i, t in enumerate(orden) if "aparece todo" in t]
    assert explicacion and caja < explicacion[0], "la caja va antes del texto"
    if contador:
        assert caja < contador[0], "la caja va antes del contador"


def test_subir_el_csv_llama_al_import_y_cuenta_lo_que_hizo():
    salida = _pintar("", csv=_FicheroFalso(), pulsa="_alm_subir",
                     respuesta_subida=SUBIDA_OK)
    assert _api.subidas, "no se llamo a la API de importacion"
    ruta, ficheros = _api.subidas[0]
    assert ruta == "/import/orders"
    assert ficheros["file"][0] == "All order-2026-11-06.csv"
    assert "31" in salida and "146" in salida and "17044" in salida
    assert "OK:" in salida


def test_subir_sin_elegir_fichero_avisa_y_no_llama_a_la_api():
    salida = _pintar("", csv=None, pulsa="_alm_subir")
    assert not _api.subidas, "no hay fichero: no se puede llamar al import"
    assert "AVISO:" in salida


def test_tras_subir_se_tira_la_cache():
    """Lo cacheado es de antes de la subida: existencias y contador."""
    antes = _st.cache_data.limpiezas
    _pintar("", csv=_FicheroFalso(), pulsa="_alm_subir",
            respuesta_subida=SUBIDA_OK)
    assert _st.cache_data.limpiezas > antes


def test_si_la_subida_falla_no_se_canta_victoria():
    """api_post devuelve None cuando la API da error."""
    salida = _pintar("", csv=_FicheroFalso(), pulsa="_alm_subir",
                     respuesta_subida=None)
    assert "OK:" not in salida


# ── que la cache no cruce clientes (regla 2) ───────────────────────────────

def test_la_clave_de_cache_lleva_la_tienda_dentro():
    """Dos tiendas distintas no pueden compartir entrada de cache.

    `st.cache_data` es global a la instancia de Streamlit. La clave lleva
    store_id y email para que Nokal no vea un pedido de Rodmat aunque nadie
    se acuerde de limpiar la cache.
    """
    _st.session_state["cached_user"] = {"store_id": "rodmat", "email": "a@x"}
    uno = pag._inquilino()
    _st.session_state["cached_user"] = {"store_id": "nokal", "email": "a@x"}
    otro = pag._inquilino()
    _st.session_state.pop("cached_user", None)
    assert uno != otro, "la misma clave para dos tiendas"
    assert "rodmat" in uno and "nokal" in otro


def test_sin_usuario_en_sesion_la_clave_no_revienta():
    _st.session_state.pop("cached_user", None)
    assert isinstance(pag._inquilino(), str)


# ── la caja de Temu, al lado de la de TikTok ───────────────────────────────

SUBIDA_TEMU_OK = {"total_rows": 1200, "inserted": 12, "updated": 3,
                  "errors": 0, "unknown_skus": []}


def test_el_plegable_nombra_las_dos_tiendas():
    salida = _pintar("")
    assert "subir el CSV de TikTok o de Temu" in salida
    assert "TikTok" in salida and "Temu" in salida


def test_subir_el_de_temu_llama_a_su_propio_import():
    """`/import/temu-orders` es el que mueve stock en Temu. El otro
    (`/import/temu`) es el extracto financiero y no crea pedidos."""
    salida = _pintar("", csv_temu=_FicheroFalso("order_export.csv",
                                                CABECERA_TEMU),
                     pulsa="_alm_subir_temu", respuesta_temu=SUBIDA_TEMU_OK)
    assert _api.subidas, "no se llamo a la API de importacion"
    ruta, ficheros = _api.subidas[0]
    assert ruta == "/import/temu-orders"
    assert ficheros["file"][0] == "order_export.csv"
    assert "12" in salida and "OK:" in salida


def test_cada_caja_llama_solo_a_la_suya():
    """Las dos cajas comparten pasada: pulsar una no puede disparar la otra."""
    _pintar("", csv=_FicheroFalso(), csv_temu=_FicheroFalso(
        "order_export.csv", CABECERA_TEMU), pulsa="_alm_subir",
        respuesta_subida=SUBIDA_OK, respuesta_temu=SUBIDA_TEMU_OK)
    assert [r for r, _ in _api.subidas] == ["/import/orders"]


def test_tras_subir_el_de_temu_se_tira_la_cache():
    antes = _st.cache_data.limpiezas
    _pintar("", csv_temu=_FicheroFalso("order_export.csv", CABECERA_TEMU),
            pulsa="_alm_subir_temu", respuesta_temu=SUBIDA_TEMU_OK)
    assert _st.cache_data.limpiezas > antes


def test_subir_temu_sin_elegir_fichero_avisa_y_no_llama_a_la_api():
    salida = _pintar("", csv_temu=None, pulsa="_alm_subir_temu")
    assert not _api.subidas
    assert "AVISO:" in salida


# ── el portero: el fichero de una tienda no entra por la caja de la otra ───

def test_el_de_temu_por_la_caja_de_tiktok_se_para_antes_de_subir():
    """Lo que esto evita, que no es un aviso cosmetico.

    El importador de TikTok no comprueba columnas: de cada fila solo mira
    "Order ID" y "SKU ID", y el export de Temu trae las dos. Sin portero
    entraria sin una queja y esos pedidos quedarian guardados como de TikTok,
    con cantidad 1 y sin estado. Desde la pantalla ya no se arregla.
    """
    salida = _pintar("", csv=_FicheroFalso("order_export.csv", CABECERA_TEMU),
                     pulsa="_alm_subir", respuesta_subida=SUBIDA_OK)
    assert not _api.subidas, "se subio un fichero de Temu como si fuera TikTok"
    assert "ERROR:" in salida and "Temu" in salida
    assert "OK:" not in salida


def test_el_de_tiktok_por_la_caja_de_temu_tampoco():
    salida = _pintar("", csv_temu=_FicheroFalso(), pulsa="_alm_subir_temu",
                     respuesta_temu=SUBIDA_TEMU_OK)
    assert not _api.subidas
    assert "ERROR:" in salida and "TikTok" in salida


def test_un_csv_que_no_se_reconoce_no_se_bloquea():
    """Si manana TikTok renombra una columna, el almacen sigue pudiendo subir.

    El portero solo se planta cuando reconoce a la OTRA tienda, no cuando no
    reconoce nada: quedarse sin poder subir es peor que el aviso del backend.
    """
    _pintar("", csv=_FicheroFalso("raro.csv", b"A,B,C"),
            pulsa="_alm_subir", respuesta_subida=SUBIDA_OK)
    assert [r for r, _ in _api.subidas] == ["/import/orders"]


def test_de_quien_es_reconoce_las_dos_cabeceras():
    assert sub.de_quien_es(CABECERA_TIKTOK) == "TikTok"
    assert sub.de_quien_es(CABECERA_TEMU) == "Temu"
    assert sub.de_quien_es(b"") is None
    assert sub.de_quien_es(None) is None


def test_ninguna_huella_vale_para_las_dos_tiendas():
    """El fallo del 30-nov: "order status" estaba como huella de TikTok y
    Temu trae esa columna. Una huella que aparece en los dos exports no
    distingue nada, y la que se mira primero se lleva el fichero."""
    for tienda, otra in (("TikTok", CABECERA_TEMU), ("Temu", CABECERA_TIKTOK)):
        ajena = otra.decode("utf-8-sig", "ignore").lower()
        coladas = [c for c in sub.COLUMNAS_PROPIAS[tienda] if c in ajena]
        assert not coladas, f"huella de {tienda} que la otra tienda tambien trae: {coladas}"


def test_el_portero_no_se_fia_de_la_primera_huella_que_acierte():
    """Aunque una se cuele en las dos listas, gana quien deja mas rastro.

    Sin esto, el orden del diccionario decide, y eso es lo que rompio la
    subida de Temu: bastaba una huella compartida para que ganase TikTok.
    """
    compartida = dict(sub.COLUMNAS_PROPIAS,
                      TikTok=("order item status",) + sub.COLUMNAS_PROPIAS["TikTok"])
    original = sub.COLUMNAS_PROPIAS
    sub.COLUMNAS_PROPIAS = compartida
    try:
        assert sub.de_quien_es(CABECERA_TEMU) == "Temu"
        assert sub.de_quien_es(CABECERA_TIKTOK) == "TikTok"
    finally:
        sub.COLUMNAS_PROPIAS = original


def test_en_empate_deja_subir_en_vez_de_plantarse():
    """Quedarse sin poder subir es peor que el aviso del backend."""
    assert sub.de_quien_es(b"Order ID,SKU ID,product name") is None


def test_de_quien_es_aguanta_bom_y_punto_y_coma():
    """TikTok manda el CSV con BOM, y a veces con punto y coma."""
    assert sub.de_quien_es(
        b"\xef\xbb\xbfOrder ID;Order Status;Seller SKU"
    ) == "TikTok"


def test_la_huella_de_temu_es_la_que_exige_el_backend():
    """Si el importador cambia de columnas obligatorias, el portero se queda
    mirando una que ya no viene y deja pasar el fichero equivocado."""
    from app.services.import_service import TEMU_PEDIDOS_COLUMNAS_MINIMAS
    exigidas = {c.lower() for c in TEMU_PEDIDOS_COLUMNAS_MINIMAS}
    assert set(sub.COLUMNAS_PROPIAS["Temu"]) <= exigidas


# ── lo que el import devuelve, dicho para quien empaqueta ──────────────────

def test_el_aviso_del_backend_se_pinta_y_no_se_canta_victoria():
    """Con el fichero equivocado el backend devuelve 0 y un warning. Sin
    pintarlo, "0 pedidos nuevos" se lee como "ya estaba todo subido"."""
    salida = _pintar("", csv_temu=_FicheroFalso("x.csv", CABECERA_TEMU),
                     pulsa="_alm_subir_temu",
                     respuesta_temu={"inserted": 0, "updated": 0,
                                     "errors": 3, "unknown_skus": [],
                                     "warning": "No parece el export de Temu"})
    assert "ERROR:No parece el export de Temu" in salida
    assert "OK:" not in salida


def test_un_sku_sin_combo_se_avisa_porque_sale_sin_piezas():
    salida = _pintar("", csv_temu=_FicheroFalso("x.csv", CABECERA_TEMU),
                     pulsa="_alm_subir_temu",
                     respuesta_temu=dict(SUBIDA_TEMU_OK,
                                         unknown_skus=["AV-NUEVO", "LT-X/2"]))
    assert "AVISO:" in salida and "sin piezas" in salida
    assert "AV-NUEVO" in salida


def test_los_anuncios_dudosos_se_avisan_sin_el_detalle_del_panel():
    """Aqui no se pueden arreglar: se dice cuantos y que avisen."""
    salida = _pintar("", csv_temu=_FicheroFalso("x.csv", CABECERA_TEMU),
                     pulsa="_alm_subir_temu",
                     respuesta_temu=dict(
                         SUBIDA_TEMU_OK,
                         a_confirmar=[{"seller_sku": "AV-FGS/3",
                                       "anuncio": "610"}],
                         sellers_duplicados=[{"seller_sku": "AV-M/3",
                                              "anuncios": ["1", "2"]}]))
    assert "ERROR:2 anuncio(s)" in salida
    assert "restando mal" in salida


def test_si_la_subida_de_temu_falla_no_se_canta_victoria():
    salida = _pintar("", csv_temu=_FicheroFalso("x.csv", CABECERA_TEMU),
                     pulsa="_alm_subir_temu", respuesta_temu=None)
    assert "OK:" not in salida


if __name__ == "__main__":
    fallos = 0
    for _n, _f in sorted(globals().items()):
        if _n.startswith("test_") and callable(_f):
            try:
                _f()
                print(f"  OK    {_n}")
            except AssertionError as e:
                fallos += 1
                print(f"  FALLA {_n}: {str(e)[:220]}")
    print("TODO OK" if not fallos else f"{fallos} fallos")
    sys.exit(1 if fallos else 0)
