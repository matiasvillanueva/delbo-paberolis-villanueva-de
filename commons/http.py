"""GET con reintentos. Lo usan el clima y los feriados."""

import time

import requests

HTTP_TIMEOUT_SECONDS = 60
HTTP_MAX_ATTEMPTS = 4
# Espera antes del primer reintento; se duplica en cada intento (15, 30, 60 s).
HTTP_BACKOFF_SECONDS = 15


class FetchError(RuntimeError):
    """La API no devolvió una respuesta válida después de los reintentos."""


def fetch(url: str) -> str:
    """Devuelve el cuerpo crudo de la respuesta.

    Reintenta ante HTTP 429, errores 5xx y fallas de red, con espera creciente. Otro 4xx
    no se reintenta: el pedido está mal y repetirlo solo gasta cuota.
    """
    for attempt in range(1, HTTP_MAX_ATTEMPTS + 1):
        try:
            response = requests.get(url, timeout=HTTP_TIMEOUT_SECONDS)
        except requests.RequestException as error:
            failure = f"{type(error).__name__}: {error}"
        else:
            if response.status_code == 200:
                return response.text
            failure = f"HTTP {response.status_code}: {response.text[:500]}"
            if response.status_code != 429 and response.status_code < 500:
                break
        if attempt < HTTP_MAX_ATTEMPTS:
            time.sleep(HTTP_BACKOFF_SECONDS * 2 ** (attempt - 1))
    raise FetchError(f"{url} falló después de {attempt} intento(s). {failure}")
